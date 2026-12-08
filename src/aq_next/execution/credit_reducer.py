"""Pure, replayable SHORT_SELL / BUY_TO_RETURN Paper state transitions.

The Ledger storage kernel invokes these transitions inside its single SQLite
transaction; they are not connected to the Paper runtime, provider, HTTP API,
or UI. Inputs remain caller-supplied and unauthenticated, so these records do
not qualify market evidence or grant product trading capability. This slice
permits only a full-debt buy-to-return; partial returns fail closed until the
contract specifies and tests how minimum interest charges carry forward.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Context, Decimal, DivisionByZero, InvalidOperation, Overflow
from decimal import ROUND_CEILING, ROUND_HALF_EVEN, localcontext
import hashlib
import json
import re
from typing import Any, Iterable, Mapping

from aq_next.execution.credit_contract import CreditPolicy, _validated_policy_snapshot
from aq_next.execution.credit_execution import (
    QUALIFICATION, CreditExecutionBinding, CreditExecutionError,
    credit_execution_capacity_key, credit_execution_event_from_record, digest, next_bound_trading_day,
    credit_price_floor_from_record, project_credit_execution, reservation_bound,
)
from aq_next.execution.credit_interest import (
    CreditInterestAccrual, CreditInterestError, accrue_credit_interest,
    begin_credit_interest, credit_interest_accrual_from_record,
    credit_interest_accrual_to_record, credit_interest_terms_from_policy,
)
from aq_next.persistence.ledger import PAPER_SIMULATED_COMMIT_DEADLINE


STATE_SCHEMA = "AQN-CREDIT-SHORT-REDUCER-STATE/4"
COMMAND_SCHEMA = "AQN-CREDIT-SHORT-REDUCER-COMMAND/3"
_IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,127}\Z")
_MONEY = re.compile(r"(?:0|[1-9][0-9]{0,17})\.[0-9]{2}\Z")
_ARITHMETIC = Context(
    prec=64, rounding=ROUND_HALF_EVEN, Emin=-999999, Emax=999999,
    capitals=1, clamp=0, flags=[],
    traps=[InvalidOperation, DivisionByZero, Overflow],
)


class CreditReducerError(ValueError):
    """Stable offline reducer rejection."""

    def __init__(self, code: str, field: str | None = None) -> None:
        self.code = code
        self.field = field
        super().__init__(code if field is None else f"{code}: {field}")


def _id(value: object, field: str) -> str:
    if type(value) is not str or _IDENTIFIER.fullmatch(value) is None:
        raise CreditReducerError("CREDIT_REDUCER_IDENTIFIER_INVALID", field)
    return value


def _money(value: object, field: str, *, positive: bool = False) -> str:
    if type(value) is not str or _MONEY.fullmatch(value) is None:
        raise CreditReducerError("CREDIT_REDUCER_MONEY_INVALID", field)
    number = Decimal(value)
    if positive and number <= 0:
        raise CreditReducerError("CREDIT_REDUCER_MONEY_INVALID", field)
    return value


def _integer(value: object, field: str, *, zero: bool = False) -> int:
    lower = 0 if zero else 1
    if type(value) is not int or not lower <= value <= 10**15:
        raise CreditReducerError("CREDIT_REDUCER_INTEGER_INVALID", field)
    return value


def _instant(value: object, field: str) -> datetime:
    if type(value) is not str or value != value.strip():
        raise CreditReducerError("CREDIT_REDUCER_TIME_INVALID", field)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise CreditReducerError("CREDIT_REDUCER_TIME_INVALID", field) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CreditReducerError("CREDIT_REDUCER_TIME_INVALID", field)
    return parsed


def _day(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditReducerError("CREDIT_REDUCER_DATE_INVALID", field)
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError as exc:
        raise CreditReducerError("CREDIT_REDUCER_DATE_INVALID", field) from exc
    return value


def _qmoney(value: Decimal, *, rounding: str = ROUND_HALF_EVEN) -> str:
    with localcontext(_ARITHMETIC):
        try:
            return format(value.quantize(Decimal("0.01"), rounding=rounding), "f")
        except (InvalidOperation, DivisionByZero, Overflow) as exc:
            raise CreditReducerError("CREDIT_REDUCER_ARITHMETIC_INVALID") from exc


def _sum_money(values: Iterable[str]) -> Decimal:
    with localcontext(_ARITHMETIC):
        total = Decimal("0.00")
        for value in values:
            total += Decimal(value)
        return total


def _free_cash(state: Mapping[str, Any]) -> Decimal:
    locked: list[str] = []
    for debt in state["debts"].values():
        if debt["status"] == "OPEN":
            locked.extend((debt["restricted_proceeds"], debt["margin_locked"]))
    for order in state["orders"].values():
        if order["status"] != "ACCEPTED":
            continue
        if order["business_type"] == "SHORT_SELL":
            locked.extend((order["margin_reserved"], order["fee_reserved"]))
        else:
            locked.append(order["extra_cash_reserved"])
    with localcontext(_ARITHMETIC):
        free = Decimal(state["cash_balance"]) - _sum_money(locked)
    if free < 0:
        raise CreditReducerError("CREDIT_REDUCER_CASH_INVARIANT")
    return free


def _detach_json(value: object, code: str) -> dict[str, Any]:
    try:
        if type(value) is not dict:
            raise TypeError
        raw = json.dumps(value, ensure_ascii=True, sort_keys=True,
                         separators=(",", ":"), allow_nan=False)
        result = json.loads(raw)
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise CreditReducerError(code) from exc
    if type(result) is not dict:
        raise CreditReducerError(code)
    return result


def _binding_record(binding: object) -> dict[str, Any]:
    if type(binding) is not CreditExecutionBinding:
        raise CreditReducerError("CREDIT_REDUCER_BINDING_INVALID")
    try:
        # Revalidate both mutable-by-reflection Python objects on every call.
        policy = _validated_policy_snapshot(binding.credit_policy)
        manifest = binding.execution_policy.manifest()
        if policy.digest != binding.credit_policy_digest:
            raise ValueError
        if digest(manifest) != binding.execution_policy_digest:
            raise ValueError
        if digest(list(binding.calendar_days)) != binding.calendar_digest:
            raise ValueError
        if type(binding.calendar_days) is not tuple or not binding.calendar_days:
            raise ValueError
        if binding.calendar_id == "":
            raise ValueError
        return _detach_json(binding.record(), "CREDIT_REDUCER_BINDING_INVALID")
    except (AttributeError, TypeError, ValueError, CreditExecutionError) as exc:
        raise CreditReducerError("CREDIT_REDUCER_BINDING_INVALID") from exc


def initial_credit_short_state(
    binding: CreditExecutionBinding, *, initial_cash: str,
    new_risk_enabled: bool = False,
) -> dict[str, Any]:
    """Build an in-memory projection genesis with finite simulated loan stock."""

    identity = _binding_record(binding)
    _money(initial_cash, "initial_cash", positive=True)
    if type(new_risk_enabled) is not bool:
        raise CreditReducerError("CREDIT_REDUCER_BOOLEAN_INVALID", "new_risk_enabled")
    policy = binding.credit_policy
    inventory = {
        item.instrument_id: {
            "total": item.quantity, "available": item.quantity,
            "reserved": 0, "outstanding": 0,
        }
        for item in policy.stock_loan_inventory.items
    }
    return {
        "schema": STATE_SCHEMA,
        "qualification": QUALIFICATION,
        "binding": identity,
        "initial_cash": initial_cash,
        "cash_balance": initial_cash,
        "new_risk_enabled": new_risk_enabled,
        "paused": False,
        "version": 0,
        "inventory": inventory,
        "orders": {},
        "debts": {},
        "event_capacity": {},
        "applied_commands": {},
    }


_STATE_FIELDS = {
    "schema", "qualification", "binding", "initial_cash", "cash_balance",
    "new_risk_enabled", "paused", "version", "inventory", "orders",
    "debts", "event_capacity", "applied_commands",
}


def _validate_applied_commands(state: dict[str, Any]) -> None:
    """Validate the reducer's complete, versioned idempotency receipt index."""
    index = state["applied_commands"]
    if len(index) != state["version"]:
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_INDEX_INVALID")
    versions: list[int] = []
    by_order: dict[str, list[dict[str, Any]]] = {}
    common = {"schema", "qualification", "command_key", "request_digest",
              "version", "status", "order_id"}
    for key, record in index.items():
        _id(key, "command_key")
        if (type(record) is not dict or set(record) != {"request_digest", "receipt"}
                or type(record["request_digest"]) is not str
                or re.fullmatch(r"[0-9a-f]{64}", record["request_digest"]) is None
                or type(record["receipt"]) is not dict):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        receipt = record["receipt"]
        status = receipt.get("status")
        order_id = receipt.get("order_id")
        if (type(status) is not str or type(order_id) is not str
                or receipt.get("schema") != COMMAND_SCHEMA
                or receipt.get("qualification") != QUALIFICATION
                or receipt.get("command_key") != key
                or receipt.get("request_digest") != record["request_digest"]):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        order_id = _id(order_id, "receipt.order_id")
        version = _integer(receipt.get("version"), "receipt.version")
        if version > state["version"]:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_INDEX_INVALID")
        versions.append(version)
        order = state["orders"].get(order_id)
        if status == "ACCEPTED":
            business_type = receipt.get("business_type")
            if business_type == "SHORT_SELL":
                expected = common | {
                    "business_type", "reserved_shares", "margin_reserved",
                    "fee_reserved", "accepted_at",
                }
                _money(receipt.get("margin_reserved"), "receipt.margin_reserved")
                _money(receipt.get("fee_reserved"), "receipt.fee_reserved")
            elif business_type == "BUY_TO_RETURN":
                expected = common | {
                    "business_type", "debt_id", "reserved_shares",
                    "extra_cash_reserved", "accepted_at",
                }
                _id(receipt.get("debt_id"), "receipt.debt_id")
                _money(receipt.get("extra_cash_reserved"), "receipt.extra_cash_reserved")
            else:
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
            _integer(receipt.get("reserved_shares"), "receipt.reserved_shares")
            _instant(receipt.get("accepted_at"), "receipt.accepted_at")
        elif status == "FILLED":
            if type(order) is not dict:
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
            if order["business_type"] == "SHORT_SELL":
                expected = common | {
                    "debt_id", "quantity", "gross", "fee", "event_id", "capacity_key",
                    "observed_at", "observation_cutoff",
                }
                _id(receipt.get("debt_id"), "receipt.debt_id")
            else:
                expected = common | {"debt_id", "quantity", "gross", "fee", "interest_paid",
                                     "event_id", "capacity_key", "observed_at",
                                     "observation_cutoff"}
                _id(receipt.get("debt_id"), "receipt.debt_id")
                _money(receipt.get("interest_paid"), "receipt.interest_paid")
            for field in ("gross", "fee"):
                _money(receipt.get(field), f"receipt.{field}")
            _integer(receipt.get("quantity"), "receipt.quantity")
            _instant(receipt.get("observed_at"), "receipt.observed_at")
            _instant(receipt.get("observation_cutoff"), "receipt.observation_cutoff")
            for field in ("event_id", "capacity_key"):
                raw = receipt.get(field)
                if type(raw) is not str or re.fullmatch(r"[0-9a-f]{64}", raw) is None:
                    raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        elif status in {"CANCELLED", "NO_FILL"}:
            expected = common | {"reason"}
            if status == "NO_FILL":
                expected |= {
                    "event_id", "capacity_key", "event_capacity",
                    "observed_at", "observation_cutoff",
                }
                _instant(receipt.get("observed_at"), "receipt.observed_at")
                _instant(receipt.get("observation_cutoff"), "receipt.observation_cutoff")
                for field in ("event_id", "capacity_key"):
                    raw = receipt.get(field)
                    if type(raw) is not str or re.fullmatch(r"[0-9a-f]{64}", raw) is None:
                        raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
                _integer(receipt.get("event_capacity"), "receipt.event_capacity")
            reason = receipt.get("reason")
            required_reason = "USER_CANCELLED" if status == "CANCELLED" else "LIMIT_NOT_MET"
            if type(reason) is not str or reason != required_reason:
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        else:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        if set(receipt) != expected or type(order) is not dict:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        by_order.setdefault(order_id, []).append(receipt)

    if any(version != expected for expected, version in enumerate(sorted(versions), 1)):
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_INDEX_INVALID")
    if set(by_order) != set(state["orders"]):
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
    for order_id, order in state["orders"].items():
        receipts = sorted(by_order[order_id], key=lambda item: item["version"])
        expected_statuses = (["ACCEPTED"] if order["status"] == "ACCEPTED"
                             else ["ACCEPTED", order["status"]])
        if [item["status"] for item in receipts] != expected_statuses:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        accepted = receipts[0]
        if (accepted["business_type"] != order["business_type"]
                or accepted["reserved_shares"] != order["quantity"]
                or accepted["accepted_at"] != order["accepted_at"]):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        if order["business_type"] == "SHORT_SELL":
            if (accepted["margin_reserved"] != order["margin_reserved"]
                    or accepted["fee_reserved"] != order["fee_reserved"]):
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        elif (accepted["debt_id"] != order["debt_id"]
              or accepted["extra_cash_reserved"] != order["extra_cash_reserved"]):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        if order["status"] == "FILLED":
            filled = receipts[-1]
            if any(filled[field] != order[field] for field in (
                "quantity", "gross", "fee", "event_id", "capacity_key",
                "observed_at", "observation_cutoff",
            )):
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
            if order["business_type"] == "SHORT_SELL":
                if filled["debt_id"] != order["debt_id"]:
                    raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
            elif (filled["debt_id"] != order["debt_id"]
                  or filled["interest_paid"] != order["interest_paid"]):
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        elif order["status"] == "NO_FILL":
            terminal = receipts[-1]
            if any(terminal[field] != order[field] for field in (
                "event_id", "capacity_key", "event_capacity",
                "observed_at", "observation_cutoff",
            )):
                raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
    for order_id, order in state["orders"].items():
        if order["business_type"] != "BUY_TO_RETURN":
            continue
        debt_id = order["debt_id"]
        opening_id = next((candidate_id for candidate_id, candidate in state["orders"].items()
                           if candidate["business_type"] == "SHORT_SELL"
                           and candidate.get("debt_id") == debt_id), None)
        if opening_id is None:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_RECEIPT_INVALID")
        opening_fill_version = next((item["version"] for item in by_order[opening_id]
                                     if item["status"] == "FILLED"), None)
        return_accept_version = next((
            item["version"] for item in by_order[order_id]
            if item["status"] == "ACCEPTED" and item["business_type"] == "BUY_TO_RETURN"
        ), None)
        if (opening_fill_version is None
                or return_accept_version is None
                or return_accept_version <= opening_fill_version):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")
    accepted_timeline = sorted(
        (next(item["version"] for item in by_order[order_id]
              if item["status"] == "ACCEPTED"),
         _instant(order["decision_at"], "order.decision_at"),
         _instant(order["accepted_at"], "order.accepted_at"))
        for order_id, order in state["orders"].items()
    )
    if any(current[1] < previous[1] or current[2] < previous[2]
           for previous, current in zip(accepted_timeline, accepted_timeline[1:])):
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")
    observation_timeline = sorted(
        (next(item["version"] for item in by_order[order_id]
              if item["status"] in {"FILLED", "NO_FILL"}),
         _instant(order["observed_at"], "order.observed_at"))
        for order_id, order in state["orders"].items()
        if order["status"] in {"FILLED", "NO_FILL"}
    )
    if any(current[1] < previous[1]
           for previous, current in zip(observation_timeline, observation_timeline[1:])):
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")
    # The two per-kind monotonic checks above are not sufficient on their own:
    # a later-version acceptance must not claim a time before an observation
    # already committed by an earlier version.  Acceptances committed before a
    # later fill remain valid, so command version is part of this comparison.
    for accept_version, _, accepted_at in accepted_timeline:
        if any(observe_version < accept_version and accepted_at < observed_at
               for observe_version, observed_at in observation_timeline):
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")


def _validated_state(state: object, binding: CreditExecutionBinding) -> dict[str, Any]:
    value = _detach_json(state, "CREDIT_REDUCER_STATE_INVALID")
    if set(value) != _STATE_FIELDS or value.get("schema") != STATE_SCHEMA:
        raise CreditReducerError("CREDIT_REDUCER_STATE_INVALID")
    if value.get("qualification") != QUALIFICATION or value.get("binding") != _binding_record(binding):
        raise CreditReducerError("CREDIT_REDUCER_BINDING_MISMATCH")
    _money(value.get("initial_cash"), "initial_cash", positive=True)
    _money(value.get("cash_balance"), "cash_balance")
    if type(value.get("new_risk_enabled")) is not bool or type(value.get("paused")) is not bool:
        raise CreditReducerError("CREDIT_REDUCER_STATE_INVALID")
    _integer(value.get("version"), "version", zero=True)
    for field in ("inventory", "orders", "debts", "event_capacity", "applied_commands"):
        if type(value.get(field)) is not dict:
            raise CreditReducerError("CREDIT_REDUCER_STATE_INVALID", field)
    # Inventory and debt quantities must reconcile, including pending orders.
    expected = {item.instrument_id: item.quantity
                for item in binding.credit_policy.stock_loan_inventory.items}
    if set(value["inventory"]) != set(expected):
        raise CreditReducerError("CREDIT_REDUCER_INVENTORY_INVALID")
    for instrument, raw in value["inventory"].items():
        if type(raw) is not dict or set(raw) != {"total", "available", "reserved", "outstanding"}:
            raise CreditReducerError("CREDIT_REDUCER_INVENTORY_INVALID")
        balances = [_integer(raw[name], name, zero=True) for name in ("total", "available", "reserved", "outstanding")]
        if balances[0] != expected[instrument] or balances[0] != sum(balances[1:]):
            raise CreditReducerError("CREDIT_REDUCER_INVENTORY_INVALID")
    reserved_inventory: dict[str, int] = {instrument: 0 for instrument in expected}
    outstanding_inventory: dict[str, int] = {instrument: 0 for instrument in expected}
    return_reservations: dict[str, int] = {}
    event_capacity_facts: dict[str, dict[str, Any]] = {}
    openings: dict[str, dict[str, Any]] = {}
    returns: dict[str, list[dict[str, Any]]] = {}
    cash_deltas: list[Decimal] = []
    for identifier, order in value["orders"].items():
        _id(identifier, "order_id")
        if type(order) is not dict:
            raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
        status = order.get("status")
        if type(status) is not str or status not in {"ACCEPTED", "FILLED", "CANCELLED", "NO_FILL"}:
            raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
        business_type = order.get("business_type")
        if type(business_type) is not str or business_type not in {"SHORT_SELL", "BUY_TO_RETURN"}:
            raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
        common_fields = {
            "business_type", "status", "instrument_id", "quantity", "limit_price",
            "target_date", "decision_at", "knowledge_cutoff", "accepted_at",
        }
        if business_type == "SHORT_SELL":
            required = common_fields | {
                "price_floor_basis", "price_floor", "price_floor_event_id",
                "margin_reserved", "fee_reserved", "gross_bound",
            }
            if status in {"FILLED", "NO_FILL"}:
                required |= {
                    "event_id", "capacity_key", "event_capacity",
                    "event_occurred_at", "event_available_at",
                    "observation_cutoff", "observed_at",
                }
            if status == "FILLED":
                required |= {"gross", "fee", "fill_price", "debt_id", "margin_released"}
        else:
            required = common_fields | {
                "debt_id", "proceeds_reserved", "margin_reserved", "extra_cash_reserved",
                "gross_bound", "fee_bound", "interest_bound",
            }
            if status in {"FILLED", "NO_FILL"}:
                required |= {
                    "event_id", "capacity_key", "event_capacity",
                    "event_occurred_at", "event_available_at",
                    "observation_cutoff", "observed_at",
                }
            if status == "FILLED":
                required |= {"gross", "fee", "interest_paid"}
        if set(order) != required:
            raise CreditReducerError("CREDIT_REDUCER_ORDER_SCHEMA_INVALID")
        quantity = _integer(order.get("quantity"), "order.quantity")
        instrument = order.get("instrument_id")
        if type(instrument) is not str or instrument not in expected:
            raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
        if business_type == "SHORT_SELL":
            for field in ("margin_reserved", "fee_reserved", "gross_bound"):
                _money(order.get(field), f"order.{field}")
        else:
            for field in ("proceeds_reserved", "margin_reserved", "extra_cash_reserved",
                          "gross_bound", "fee_bound", "interest_bound"):
                _money(order.get(field), f"order.{field}")
            _id(order.get("debt_id"), "order.debt_id")
        _money(order.get("limit_price"), "order.limit_price", positive=True)
        if business_type == "SHORT_SELL":
            _money(order.get("price_floor"), "order.price_floor", positive=True)
            floor_basis = order.get("price_floor_basis")
            if (type(floor_basis) is not str
                        or floor_basis not in {
                            "LATEST_TRADE", "PREVIOUS_CLOSE",
                            "PAPER_SIMULATED_BAR_CLOSE", "PAPER_SIMULATED_PREVIOUS_CLOSE",
                        }
                        or (
                            floor_basis.startswith("PAPER_SIMULATED_")
                            and binding.execution_policy.simulation_closeout_policy_id
                            != PAPER_SIMULATED_COMMIT_DEADLINE
                        )
                    or Decimal(order["limit_price"]) < Decimal(order["price_floor"])
                    or type(order.get("price_floor_event_id")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", order["price_floor_event_id"]) is None):
                raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_INVALID")
        target_date = _day(order.get("target_date"), "order.target_date")
        decision = _instant(order.get("decision_at"), "order.decision_at")
        knowledge_cutoff = _instant(
            order.get("knowledge_cutoff"), "order.knowledge_cutoff",
        )
        accepted_at = _instant(order.get("accepted_at"), "order.accepted_at")
        if (not knowledge_cutoff <= decision <= accepted_at
                or decision.date().isoformat() != target_date
                or accepted_at.date().isoformat() != target_date):
            raise CreditReducerError("CREDIT_REDUCER_ACCEPTANCE_TIME_INVALID")
        if status == "ACCEPTED":
            if business_type == "SHORT_SELL":
                for field in ("margin_reserved", "fee_reserved", "gross_bound"):
                    _money(order[field], f"order.{field}")
                reserved_inventory[instrument] += quantity
            else:
                for field in ("proceeds_reserved", "margin_reserved", "extra_cash_reserved",
                              "gross_bound", "fee_bound", "interest_bound"):
                    _money(order[field], f"order.{field}")
                debt_id = order.get("debt_id")
                if type(debt_id) is not str:
                    raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
                return_reservations[debt_id] = return_reservations.get(debt_id, 0) + quantity
        elif status == "FILLED":
            for field in ("gross", "fee"):
                _money(order.get(field), f"order.{field}")
            event_id = order.get("event_id")
            if type(event_id) is not str or re.fullmatch(r"[0-9a-f]{64}", event_id) is None:
                raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
            capacity_key = order.get("capacity_key")
            if type(capacity_key) is not str or re.fullmatch(r"[0-9a-f]{64}", capacity_key) is None:
                raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
            event_capacity = _integer(order.get("event_capacity"), "order.event_capacity")
            event_occurred = _instant(
                order.get("event_occurred_at"), "order.event_occurred_at",
            )
            event_available = _instant(
                order.get("event_available_at"), "order.event_available_at",
            )
            observation_cutoff = _instant(
                order.get("observation_cutoff"), "order.observation_cutoff",
            )
            observed_at = _instant(order.get("observed_at"), "order.observed_at")
            if not accepted_at < event_occurred <= event_available <= observation_cutoff <= observed_at:
                raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
            if any(moment.date().isoformat() != target_date for moment in (
                event_occurred, event_available, observation_cutoff, observed_at,
            )):
                raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
            if event_capacity < quantity:
                raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_INVALID")
            event_facts = event_capacity_facts.setdefault(capacity_key, {
                "capacity": event_capacity, "used": 0, "event_id": event_id,
            })
            if (event_facts["capacity"] != event_capacity
                    or event_facts["event_id"] != event_id):
                raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_IDENTITY_MISMATCH")
            event_facts["used"] += quantity
            if business_type == "SHORT_SELL":
                _money(order.get("fill_price"), "order.fill_price", positive=True)
                _money(order.get("margin_reserved"), "order.margin_reserved")
                _money(order.get("fee_reserved"), "order.fee_reserved")
                _money(order.get("gross_bound"), "order.gross_bound")
                _money(order.get("margin_released"), "order.margin_released")
                debt_id = order.get("debt_id")
                if (type(debt_id) is not str or debt_id != f"DEBT:{identifier}"
                        or debt_id in openings):
                    raise CreditReducerError("CREDIT_REDUCER_ORDER_DEBT_BINDING_INVALID")
                with localcontext(_ARITHMETIC):
                    actual_margin = _qmoney(
                        Decimal(order["margin_reserved"]) - Decimal(order["margin_released"])
                    )
                if (Decimal(actual_margin) < 0
                        or Decimal(order["gross"]) > Decimal(order["gross_bound"])
                        or Decimal(order["fee"]) > Decimal(order["fee_reserved"])):
                    raise CreditReducerError("CREDIT_REDUCER_ORDER_RESERVE_INVALID")
                openings[debt_id] = {
                    "quantity": quantity, "gross": order["gross"],
                    "price": order["fill_price"], "margin": actual_margin,
                    "target_date": order["target_date"], "instrument_id": instrument,
                }
                cash_deltas.extend((Decimal(order["gross"]), Decimal(order["fee"]).copy_negate()))
            else:
                for field in ("interest_paid", "proceeds_reserved", "margin_reserved",
                              "extra_cash_reserved", "gross_bound", "fee_bound", "interest_bound"):
                    _money(order.get(field), f"order.{field}")
                debt_id = order.get("debt_id")
                if type(debt_id) is not str:
                    raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
                if (Decimal(order["gross"]) > Decimal(order["gross_bound"])
                        or Decimal(order["fee"]) > Decimal(order["fee_bound"])
                        or Decimal(order["interest_paid"]) > Decimal(order["interest_bound"])):
                    raise CreditReducerError("CREDIT_REDUCER_ORDER_RESERVE_INVALID")
                returns.setdefault(debt_id, []).append(order)
                cash_deltas.extend((
                    Decimal(order["gross"]).copy_negate(),
                    Decimal(order["fee"]).copy_negate(),
                    Decimal(order["interest_paid"]).copy_negate(),
                ))
        elif status == "NO_FILL":
            event_id = order.get("event_id")
            capacity_key = order.get("capacity_key")
            if (type(event_id) is not str or re.fullmatch(r"[0-9a-f]{64}", event_id) is None
                    or type(capacity_key) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", capacity_key) is None):
                raise CreditReducerError("CREDIT_REDUCER_ORDER_INVALID")
            event_capacity = _integer(order.get("event_capacity"), "order.event_capacity")
            event_occurred = _instant(
                order.get("event_occurred_at"), "order.event_occurred_at",
            )
            event_available = _instant(
                order.get("event_available_at"), "order.event_available_at",
            )
            observation_cutoff = _instant(
                order.get("observation_cutoff"), "order.observation_cutoff",
            )
            observed_at = _instant(order.get("observed_at"), "order.observed_at")
            if not accepted_at < event_occurred <= event_available <= observation_cutoff <= observed_at:
                raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
            if any(moment.date().isoformat() != target_date for moment in (
                event_occurred, event_available, observation_cutoff, observed_at,
            )):
                raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
            event_facts = event_capacity_facts.setdefault(capacity_key, {
                "capacity": event_capacity, "used": 0, "event_id": event_id,
            })
            if (event_facts["capacity"] != event_capacity
                    or event_facts["event_id"] != event_id):
                raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_IDENTITY_MISMATCH")
    if set(value["debts"]) != set(openings):
        raise CreditReducerError("CREDIT_REDUCER_DEBT_OPENING_BIJECTION_INVALID")
    for order in value["orders"].values():
        if order["business_type"] == "BUY_TO_RETURN":
            opening = openings.get(order["debt_id"])
            if opening is None or order["quantity"] != opening["quantity"]:
                raise CreditReducerError("CREDIT_REDUCER_PARTIAL_RETURN_UNSUPPORTED")
    for identifier, debt in value["debts"].items():
        _id(identifier, "debt_id")
        if type(debt) is not dict:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        debt_status = debt.get("status")
        if type(debt_status) is not str or debt_status not in {"OPEN", "CLOSED"}:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        debt_fields = {
            "status", "instrument_id", "quantity", "reserved_quantity", "open_date",
            "maturity_date", "open_price", "open_gross", "interest_base",
            "interest_last_day", "interest_accrual", "restricted_proceeds", "margin_locked",
            "policy_digest", "execution_policy_digest", "calendar_digest",
        }
        if "last_return_date" in debt:
            debt_fields.add("last_return_date")
        if set(debt) != debt_fields:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_SCHEMA_INVALID")
        if (debt_status == "CLOSED") != ("last_return_date" in debt):
            raise CreditReducerError("CREDIT_REDUCER_DEBT_RETURN_DATE_INVALID")
        if "last_return_date" in debt:
            _day(debt["last_return_date"], "debt.last_return_date")
        _integer(debt.get("quantity"), "debt.quantity", zero=True)
        _integer(debt.get("reserved_quantity"), "debt.reserved_quantity", zero=True)
        _money(debt.get("restricted_proceeds"), "debt.restricted_proceeds")
        _money(debt.get("margin_locked"), "debt.margin_locked")
        if debt["reserved_quantity"] > debt["quantity"]:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        instrument = debt.get("instrument_id")
        if type(instrument) is not str or instrument not in expected:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        _day(debt.get("open_date"), "debt.open_date")
        _day(debt.get("maturity_date"), "debt.maturity_date")
        _day(debt.get("interest_last_day"), "debt.interest_last_day")
        expected_maturity = (
            date.fromisoformat(debt["open_date"])
            + timedelta(days=binding.credit_policy.max_contract_days)
        ).isoformat()
        if debt["maturity_date"] != expected_maturity:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_MATURITY_INVALID")
        for field in ("open_price", "open_gross", "interest_base"):
            _money(debt.get(field), f"debt.{field}", positive=True)
        for field in ("policy_digest", "execution_policy_digest", "calendar_digest"):
            raw = debt.get(field)
            if type(raw) is not str or re.fullmatch(r"[0-9a-f]{64}", raw) is None:
                raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        if (debt["policy_digest"] != binding.credit_policy_digest
                or debt["execution_policy_digest"] != binding.execution_policy_digest
                or debt["calendar_digest"] != binding.calendar_digest):
            raise CreditReducerError("CREDIT_REDUCER_DEBT_BINDING_MISMATCH")
        if debt["status"] == "OPEN":
            if debt["quantity"] < 1:
                raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
            outstanding_inventory[instrument] += debt["quantity"]
        elif debt["quantity"] != 0 or debt["reserved_quantity"] != 0:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INVALID")
        opening = openings.get(identifier)
        if opening is None:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_ORIGIN_MISSING")
        return_orders = returns.get(identifier, [])
        returned_quantity = sum(item["quantity"] for item in return_orders)
        if returned_quantity not in {0, opening["quantity"]}:
            raise CreditReducerError("CREDIT_REDUCER_PARTIAL_RETURN_UNSUPPORTED")
        if (debt["instrument_id"] != opening["instrument_id"]
                or debt["open_date"] != opening["target_date"]
                or debt["open_price"] != opening["price"]
                or debt["open_gross"] != opening["gross"]
                or debt["interest_base"] != opening["gross"]
                or debt["quantity"] != opening["quantity"] - returned_quantity
                or debt["status"] != ("OPEN" if debt["quantity"] else "CLOSED")):
            raise CreditReducerError("CREDIT_REDUCER_DEBT_EVOLUTION_INVALID")
        with localcontext(_ARITHMETIC):
            expected_proceeds = Decimal(opening["gross"]) - sum(
                (Decimal(item["proceeds_reserved"]) for item in return_orders), Decimal("0.00")
            )
            expected_margin = Decimal(opening["margin"]) - sum(
                (Decimal(item["margin_reserved"]) for item in return_orders), Decimal("0.00")
            )
        if (Decimal(debt["restricted_proceeds"]) != expected_proceeds
                or Decimal(debt["margin_locked"]) != expected_margin
                or expected_proceeds < 0 or expected_margin < 0):
            raise CreditReducerError("CREDIT_REDUCER_DEBT_COLLATERAL_INVALID")
        if debt["reserved_quantity"] != return_reservations.get(identifier, 0):
            raise CreditReducerError("CREDIT_REDUCER_DEBT_RESERVATION_INVALID")
        try:
            interest_state = credit_interest_accrual_from_record(
                debt["interest_accrual"], binding.credit_policy, "SHORT_LOAN",
                debt["interest_base"], expected_policy_digest=binding.credit_policy_digest,
            )
        except (KeyError, CreditInterestError) as exc:
            raise CreditReducerError("CREDIT_REDUCER_DEBT_INTEREST_INVALID") from exc
        if debt["interest_last_day"] != debt["open_date"]:
            raise CreditReducerError("CREDIT_REDUCER_INTEREST_CURSOR_INVALID")
        if debt_status == "OPEN":
            if ("last_return_date" in debt or interest_state.closed
                    or interest_state.actual_days != 0
                    or interest_state.charge_days != 0
                    or interest_state.charged_before != "0.00"
                    or interest_state.charged_amount != "0.00"
                    or interest_state.incremental_amount != "0.00"
                    or return_orders):
                raise CreditReducerError("CREDIT_REDUCER_DEBT_INTEREST_STATE_INVALID")
        else:
            if len(return_orders) != 1:
                raise CreditReducerError("CREDIT_REDUCER_DEBT_INTEREST_STATE_INVALID")
            settled_order = return_orders[0]
            expected_days = (
                date.fromisoformat(debt["last_return_date"])
                - date.fromisoformat(debt["open_date"])
            ).days
            if (debt["last_return_date"] != settled_order["target_date"]
                    or expected_days < 0
                    or not interest_state.closed
                    or interest_state.actual_days != expected_days
                    or interest_state.incremental_amount != settled_order["interest_paid"]):
                raise CreditReducerError("CREDIT_REDUCER_DEBT_INTEREST_STATE_INVALID")
    for instrument, row in value["inventory"].items():
        if row["reserved"] != reserved_inventory[instrument] or row["outstanding"] != outstanding_inventory[instrument]:
            raise CreditReducerError("CREDIT_REDUCER_INVENTORY_INVALID")
    for key, capacity in value["event_capacity"].items():
        if type(key) is not str or re.fullmatch(r"[0-9a-f]{64}", key) is None:
            raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_INVALID")
        if (type(capacity) is not dict
                or set(capacity) != {"capacity", "used", "event_id"}
                or type(capacity["capacity"]) is not int or type(capacity["used"]) is not int
                or capacity["capacity"] < 1 or not 0 <= capacity["used"] <= capacity["capacity"]
                or type(capacity["event_id"]) is not str
                or re.fullmatch(r"[0-9a-f]{64}", capacity["event_id"]) is None):
            raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_INVALID")
        if capacity != event_capacity_facts.get(key):
            raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_INVALID")
    if set(value["event_capacity"]) != set(event_capacity_facts):
        raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_INVALID")
    with localcontext(_ARITHMETIC):
        expected_cash = Decimal(value["initial_cash"]) + sum(cash_deltas, Decimal("0.00"))
    if expected_cash != Decimal(value["cash_balance"]):
        raise CreditReducerError("CREDIT_REDUCER_CASH_REPLAY_INVALID")
    _validate_applied_commands(value)
    if _free_cash(value) < 0:
        raise CreditReducerError("CREDIT_REDUCER_CASH_INVARIANT")
    return value


def _command(command: object) -> dict[str, Any]:
    return _detach_json(command, "CREDIT_REDUCER_COMMAND_INVALID")


def _expect(command: dict[str, Any], fields: set[str], kind: str) -> None:
    expected = fields | {"schema", "kind", "command_key", "expected_version"}
    if set(command) != expected or command.get("schema") != COMMAND_SCHEMA or command.get("kind") != kind:
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_SCHEMA_INVALID")
    _id(command.get("command_key"), "command_key")
    _integer(command.get("expected_version"), "expected_version", zero=True)


def _eligibility(policy: CreditPolicy, instrument_id: str) -> bool:
    return any(item.instrument_id == instrument_id and item.short_eligible
               for item in policy.eligibility.entries)


def _fee_interest_at(
    binding: CreditExecutionBinding, debt: dict[str, Any], target_date: str,
) -> tuple[CreditInterestAccrual, str]:
    _day(target_date, "target_date")
    prior = credit_interest_accrual_from_record(
        debt["interest_accrual"], binding.credit_policy, "SHORT_LOAN",
        debt["interest_base"], expected_policy_digest=binding.credit_policy_digest,
    )
    days = (date.fromisoformat(target_date) - date.fromisoformat(debt["interest_last_day"])).days
    if days < 0:
        raise CreditReducerError("CREDIT_REDUCER_INTEREST_TIME_REVERSED")
    accrual = accrue_credit_interest(
        prior, days, closing=True, expected_policy_digest=binding.credit_policy_digest,
    )
    return accrual, accrual.incremental_amount


def _require_accepted_order_tail(
    state: Mapping[str, Any], binding: CreditExecutionBinding,
) -> None:
    if (state["paused"]
            and not binding.credit_policy.risk_disposition_permission.accepted_order_tail_while_paused):
        raise CreditReducerError("CREDIT_REDUCER_ACCEPTED_ORDER_TAIL_DISABLED_WHILE_PAUSED")


def _require_non_decreasing_order_decision(
    state: Mapping[str, Any], decision: datetime, accepted_at: datetime,
) -> None:
    latest_decision = max(
        (_instant(order["decision_at"], "order.decision_at")
         for order in state["orders"].values()), default=None,
    )
    latest_acceptance = max(
        (_instant(order["accepted_at"], "order.accepted_at")
         for order in state["orders"].values()), default=None,
    )
    latest_observation = max(
        (_instant(order["observed_at"], "order.observed_at")
         for order in state["orders"].values() if "observed_at" in order),
        default=None,
    )
    if ((latest_decision is not None and decision < latest_decision)
            or (latest_acceptance is not None and accepted_at < latest_acceptance)
            or (latest_observation is not None and accepted_at < latest_observation)):
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")


def _pro_rata(value: str, part: int, total: int) -> str:
    if part == total:
        return value
    with localcontext(_ARITHMETIC):
        return _qmoney(Decimal(value) * Decimal(part) / Decimal(total))


def _apply_accept_short(
    state: dict[str, Any], command: dict[str, Any], binding: CreditExecutionBinding,
) -> dict[str, Any]:
    _expect(command, {
        "order_id", "instrument_id", "quantity", "limit_price", "target_date",
        "decision_at", "knowledge_cutoff", "accepted_at",
        "price_floor_basis", "price_floor_record",
    }, "ACCEPT_SHORT")
    order_id = _id(command["order_id"], "order_id")
    instrument = command["instrument_id"]
    quantity = _integer(command["quantity"], "quantity")
    limit = _money(command["limit_price"], "limit_price", positive=True)
    target_day = _day(command["target_date"], "target_date")
    decision = _instant(command["decision_at"], "decision_at")
    cutoff = _instant(command["knowledge_cutoff"], "knowledge_cutoff")
    accepted_at = _instant(command["accepted_at"], "accepted_at")
    if (not cutoff <= decision <= accepted_at
            or any(moment.date().isoformat() != target_day
                   for moment in (decision, accepted_at))):
        raise CreditReducerError("CREDIT_REDUCER_DECISION_TIME_INVALID")
    _require_non_decreasing_order_decision(state, decision, accepted_at)
    if target_day not in binding.calendar_days:
        raise CreditReducerError("CREDIT_REDUCER_CALENDAR_DATE_INVALID")
    floor_basis = command["price_floor_basis"]
    if (type(floor_basis) is not str
            or floor_basis not in {
                "LATEST_TRADE", "PREVIOUS_CLOSE",
                "PAPER_SIMULATED_BAR_CLOSE", "PAPER_SIMULATED_PREVIOUS_CLOSE",
            }):
        raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_BASIS_INVALID")
    floor_record = command["price_floor_record"]
    # Older internal reducer commands stored a full execution event as their
    # price floor. Keep replay compatibility, while all new source-backed
    # floors use the capacity-free PRICE_FLOOR schema.
    try:
        if type(floor_record) is dict and floor_record.get("schema") == "AQN-CREDIT-EXECUTION-EVENT/1":
            floor_event = credit_execution_event_from_record(floor_record, binding)
            floor_instrument = floor_event.instrument_id
            floor_date = floor_event.target_date
            floor_available = floor_event.available_at
            floor_occurred = floor_event.occurred_at
            floor_price = floor_event.price
            floor_liquidity_basis = floor_event.liquidity_basis
            expected_basis = "TRADE"
            legacy_floor = True
        else:
            floor_event = credit_price_floor_from_record(floor_record, binding)
            floor_instrument = floor_event.instrument_id
            floor_date = floor_event.target_date
            floor_available = floor_event.available_at
            floor_occurred = floor_event.occurred_at
            floor_price = floor_event.price
            floor_liquidity_basis = None
            expected_basis = floor_event.basis
            legacy_floor = False
    except CreditExecutionError as exc:
        raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_EVIDENCE_INVALID") from exc
    basis_matches = (
        floor_liquidity_basis == "TRADE"
        and floor_basis in {"LATEST_TRADE", "PREVIOUS_CLOSE"}
        if legacy_floor else expected_basis == floor_basis
    )
    if (floor_instrument != instrument
            or _instant(floor_available, "price_floor.available_at") > cutoff
            or _instant(floor_occurred, "price_floor.occurred_at") > decision
            or not basis_matches):
        raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_EVIDENCE_INVALID")
    if floor_basis in {"LATEST_TRADE", "PAPER_SIMULATED_BAR_CLOSE"}:
        if floor_date != target_day:
            raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_EVIDENCE_INVALID")
    else:
        try:
            index = binding.calendar_days.index(target_day)
            previous_day = binding.calendar_days[index - 1] if index > 0 else None
        except ValueError:
            previous_day = None
        if previous_day is None or floor_date != previous_day:
            raise CreditReducerError("CREDIT_REDUCER_PRICE_FLOOR_EVIDENCE_INVALID")
    if Decimal(limit) < Decimal(floor_price):
        raise CreditReducerError("CREDIT_REDUCER_SHORT_LIMIT_BELOW_PRICE_FLOOR")
    if not state["new_risk_enabled"] or state["paused"]:
        raise CreditReducerError("CREDIT_REDUCER_NEW_RISK_DISABLED")
    if binding.credit_policy.equity_coverage.status != "COMPLETE_FOR_NEW_RISK":
        raise CreditReducerError("CREDIT_REDUCER_EQUITY_COVERAGE_INCOMPLETE")
    evidence_revisions = (
        binding.credit_policy.stock_loan_inventory,
        binding.credit_policy.eligibility.evidence,
        binding.credit_policy.fee_policy.source,
        binding.credit_policy.policy_source,
        binding.credit_policy.market_rules,
        binding.credit_policy.equity_coverage.evidence,
    )
    if (_instant(binding.execution_policy.known_at, "execution_policy.known_at") > cutoff
            or any(_instant(source.available_at, "policy_evidence.available_at") > cutoff
                   for source in evidence_revisions)):
        raise CreditReducerError("CREDIT_REDUCER_POLICY_NOT_KNOWN_AT_DECISION")
    if type(instrument) is not str or not _eligibility(binding.credit_policy, instrument):
        raise CreditReducerError("CREDIT_REDUCER_INSTRUMENT_NOT_ELIGIBLE")
    inventory = state["inventory"].get(instrument)
    if inventory is None:
        raise CreditReducerError("CREDIT_REDUCER_NO_LOAN_INVENTORY")
    try:
        rule = binding.execution_policy.rule_for_instrument(instrument)
    except Exception as exc:
        raise CreditReducerError("CREDIT_REDUCER_EXECUTION_RULE_MISSING") from exc
    if quantity > rule.max_quantity or quantity % rule.buy_step:
        raise CreditReducerError("CREDIT_REDUCER_QUANTITY_OUT_OF_POLICY")
    if quantity > inventory["available"]:
        raise CreditReducerError("CREDIT_REDUCER_LOAN_INVENTORY_EXHAUSTED")
    if order_id in state["orders"] or f"DEBT:{order_id}" in state["debts"]:
        raise CreditReducerError("CREDIT_REDUCER_ORDER_ID_REUSED")
    try:
        gross_bound, fee_bound = reservation_bound(
            binding, business_type="SHORT_SELL", instrument_id=instrument,
            quantity=quantity, limit_price=limit, at=command["decision_at"],
        )
    except CreditExecutionError as exc:
        raise CreditReducerError("CREDIT_REDUCER_RESERVATION_INVALID") from exc
    with localcontext(_ARITHMETIC):
        margin = _qmoney(
            Decimal(gross_bound) * Decimal(binding.credit_policy.initial_short_margin_ratio),
            rounding=ROUND_CEILING,
        )
    with localcontext(_ARITHMETIC):
        required_cash = Decimal(margin) + Decimal(fee_bound)
    if _free_cash(state) < required_cash:
        raise CreditReducerError("CREDIT_REDUCER_INSUFFICIENT_FREE_CASH")
    inventory["available"] -= quantity
    inventory["reserved"] += quantity
    state["orders"][order_id] = {
        "business_type": "SHORT_SELL", "status": "ACCEPTED",
        "instrument_id": instrument, "quantity": quantity,
        "limit_price": limit, "target_date": target_day,
        "decision_at": command["decision_at"], "knowledge_cutoff": command["knowledge_cutoff"],
        "accepted_at": command["accepted_at"],
        "price_floor_basis": floor_basis, "price_floor": floor_event.price,
        "price_floor_event_id": floor_event.evidence_id,
        "margin_reserved": margin, "fee_reserved": fee_bound,
        "gross_bound": gross_bound,
    }
    return {"status": "ACCEPTED", "order_id": order_id,
            "business_type": "SHORT_SELL", "reserved_shares": quantity,
            "margin_reserved": margin, "fee_reserved": fee_bound,
            "accepted_at": command["accepted_at"]}


def _event_and_projection(
    state: dict[str, Any], order: dict[str, Any], event_record: object,
    observed_at: object, observation_cutoff: object, binding: CreditExecutionBinding,
):
    try:
        event = credit_execution_event_from_record(event_record, binding)
        observed = _instant(observed_at, "observed_at")
        cutoff = _instant(observation_cutoff, "observation_cutoff")
        accepted = _instant(order["accepted_at"], "accepted_at")
        occurred = _instant(event.occurred_at, "occurred_at")
        available = _instant(event.available_at, "available_at")
        latest = max(
            (_instant(candidate["observed_at"], "order.observed_at")
             for candidate in state["orders"].values()
             if "observed_at" in candidate),
            default=None,
        )
        if (event.target_date != order["target_date"]
                or event.instrument_id != order["instrument_id"]
                or not accepted < occurred <= available <= cutoff <= observed
                or any(moment.date().isoformat() != order["target_date"] for moment in (
                    accepted, occurred, available, cutoff, observed,
                ))):
            raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
        if latest is not None and observed < latest:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")
        projection = project_credit_execution(
            binding, business_type=order["business_type"],
            instrument_id=order["instrument_id"], quantity=order["quantity"],
            limit_price=order["limit_price"], accepted_at=order["accepted_at"],
            observed_at=observed_at, observation_cutoff=observation_cutoff,
            event_record=event_record,
        )
    except CreditExecutionError as exc:
        raise CreditReducerError("CREDIT_REDUCER_EXECUTION_REJECTED") from exc
    except KeyError as exc:
        raise CreditReducerError("CREDIT_REDUCER_EXECUTION_REJECTED") from exc
    capacity = state["event_capacity"].get(projection.capacity_key)
    used = 0 if capacity is None else capacity["used"]
    if (capacity is not None
            and (capacity["capacity"] != event.executable_quantity
                 or capacity["event_id"] != event.evidence_id)):
        raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_IDENTITY_MISMATCH")
    if used + order["quantity"] > event.executable_quantity:
        raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_EXHAUSTED")
    return event, projection, used


def _apply_execute_short(
    state: dict[str, Any], command: dict[str, Any], binding: CreditExecutionBinding,
) -> dict[str, Any]:
    _expect(command, {
        "order_id", "event_record", "observed_at", "observation_cutoff",
    }, "EXECUTE_SHORT")
    order_id = _id(command["order_id"], "order_id")
    order = state["orders"].get(order_id)
    if order is None or order["status"] != "ACCEPTED" or order["business_type"] != "SHORT_SELL":
        raise CreditReducerError("CREDIT_REDUCER_ORDER_NOT_OPEN")
    _require_accepted_order_tail(state, binding)
    event, projection, used = _event_and_projection(
        state, order, command["event_record"], command["observed_at"],
        command["observation_cutoff"], binding,
    )
    if Decimal(projection.fee_amount) > Decimal(order["fee_reserved"]):
        raise CreditReducerError("CREDIT_REDUCER_FEE_EXCEEDS_RESERVE")
    with localcontext(_ARITHMETIC):
        margin = _qmoney(
            Decimal(projection.gross_amount) * Decimal(binding.credit_policy.initial_short_margin_ratio),
            rounding=ROUND_CEILING,
        )
        cash = _qmoney(Decimal(state["cash_balance"]) + Decimal(projection.gross_amount)
                       - Decimal(projection.fee_amount))
    if Decimal(margin) > Decimal(order["margin_reserved"]):
        raise CreditReducerError("CREDIT_REDUCER_MARGIN_EXCEEDS_RESERVE")
    instrument = order["instrument_id"]
    inventory = state["inventory"][instrument]
    inventory["reserved"] -= order["quantity"]
    inventory["outstanding"] += order["quantity"]
    debt_id = f"DEBT:{order_id}"
    terms = credit_interest_terms_from_policy(
        binding.credit_policy, "SHORT_LOAN", projection.gross_amount,
        expected_policy_digest=binding.credit_policy_digest,
    )
    accrual = begin_credit_interest(terms, expected_policy_digest=binding.credit_policy_digest)
    with localcontext(_ARITHMETIC):
        margin_released = _qmoney(
            Decimal(order["margin_reserved"]) - Decimal(margin)
        )
    state["debts"][debt_id] = {
        "status": "OPEN", "instrument_id": instrument,
        "quantity": order["quantity"], "reserved_quantity": 0,
        "open_date": event.target_date,
        "maturity_date": (date.fromisoformat(event.target_date)
                          + timedelta(days=binding.credit_policy.max_contract_days)).isoformat(),
        "open_price": event.price, "open_gross": projection.gross_amount,
        "interest_base": projection.gross_amount,
        "interest_last_day": event.target_date,
        "interest_accrual": credit_interest_accrual_to_record(
            accrual, expected_policy_digest=binding.credit_policy_digest,
        ),
        "restricted_proceeds": projection.gross_amount,
        "margin_locked": margin,
        "policy_digest": binding.credit_policy_digest,
        "execution_policy_digest": binding.execution_policy_digest,
        "calendar_digest": binding.calendar_digest,
    }
    state["cash_balance"] = cash
    order.update({"status": "FILLED", "gross": projection.gross_amount,
                  "fee": projection.fee_amount, "fill_price": event.price,
                  "event_id": event.evidence_id,
                  "event_occurred_at": event.occurred_at,
                  "event_available_at": event.available_at,
                  "observation_cutoff": command["observation_cutoff"],
                  "observed_at": command["observed_at"],
                  "event_capacity": event.executable_quantity,
                  "capacity_key": projection.capacity_key,
                  "debt_id": debt_id, "margin_released": margin_released})
    state["event_capacity"][projection.capacity_key] = {
        "capacity": event.executable_quantity, "used": used + order["quantity"],
        "event_id": event.evidence_id,
    }
    return {"status": "FILLED", "order_id": order_id, "debt_id": debt_id,
            "quantity": order["quantity"], "gross": projection.gross_amount,
            "fee": projection.fee_amount, "event_id": event.evidence_id,
            "capacity_key": projection.capacity_key,
            "observation_cutoff": command["observation_cutoff"],
            "observed_at": command["observed_at"]}


def _apply_accept_return(
    state: dict[str, Any], command: dict[str, Any], binding: CreditExecutionBinding,
) -> dict[str, Any]:
    _expect(command, {
        "order_id", "debt_id", "quantity", "limit_price", "target_date",
        "decision_at", "knowledge_cutoff", "accepted_at",
    }, "ACCEPT_RETURN")
    order_id = _id(command["order_id"], "order_id")
    debt_id = _id(command["debt_id"], "debt_id")
    debt = state["debts"].get(debt_id)
    if debt is None or debt["status"] != "OPEN":
        raise CreditReducerError("CREDIT_REDUCER_DEBT_NOT_OPEN")
    quantity = _integer(command["quantity"], "quantity")
    if quantity != debt["quantity"]:
        raise CreditReducerError("CREDIT_REDUCER_PARTIAL_RETURN_UNSUPPORTED")
    limit = _money(command["limit_price"], "limit_price", positive=True)
    target_day = _day(command["target_date"], "target_date")
    decision = _instant(command["decision_at"], "decision_at")
    cutoff = _instant(command["knowledge_cutoff"], "knowledge_cutoff")
    accepted_at = _instant(command["accepted_at"], "accepted_at")
    if (not cutoff <= decision <= accepted_at
            or any(moment.date().isoformat() != target_day
                   for moment in (decision, accepted_at))):
        raise CreditReducerError("CREDIT_REDUCER_DECISION_TIME_INVALID")
    _require_non_decreasing_order_decision(state, decision, accepted_at)
    if (state["paused"]
            and not binding.credit_policy.risk_disposition_permission.new_reducing_orders_while_paused):
        raise CreditReducerError("CREDIT_REDUCER_REDUCING_ORDERS_DISABLED_WHILE_PAUSED")
    if target_day not in binding.calendar_days:
        raise CreditReducerError("CREDIT_REDUCER_CALENDAR_DATE_INVALID")
    try:
        return_day = next_bound_trading_day(binding, debt["open_date"])
    except CreditExecutionError as exc:
        raise CreditReducerError("CREDIT_REDUCER_NEXT_TRADING_DAY_UNAVAILABLE") from exc
    if target_day < return_day:
        raise CreditReducerError("CREDIT_REDUCER_T1_RETURN_BLOCKED")
    if target_day > debt["maturity_date"]:
        raise CreditReducerError("CREDIT_REDUCER_CONTRACT_MATURED")
    if quantity > debt["quantity"] - debt["reserved_quantity"]:
        raise CreditReducerError("CREDIT_REDUCER_DEBT_QUANTITY_UNAVAILABLE")
    try:
        rule = binding.execution_policy.rule_for_instrument(debt["instrument_id"])
        if quantity > rule.max_quantity or quantity % rule.buy_step:
            raise CreditReducerError("CREDIT_REDUCER_QUANTITY_OUT_OF_POLICY")
        gross_bound, fee_bound = reservation_bound(
            binding, business_type="BUY_TO_RETURN", instrument_id=debt["instrument_id"],
            quantity=quantity, limit_price=limit, at=command["decision_at"],
        )
        _, interest_bound = _fee_interest_at(binding, debt, target_day)
    except CreditExecutionError as exc:
        raise CreditReducerError("CREDIT_REDUCER_RESERVATION_INVALID") from exc
    except CreditInterestError as exc:
        raise CreditReducerError("CREDIT_REDUCER_INTEREST_INVALID") from exc
    allocated_proceeds = _pro_rata(debt["restricted_proceeds"], quantity, debt["quantity"])
    allocated_margin = _pro_rata(debt["margin_locked"], quantity, debt["quantity"])
    with localcontext(_ARITHMETIC):
        cost_bound = Decimal(gross_bound) + Decimal(fee_bound) + Decimal(interest_bound)
        extra_cash = max(Decimal("0.00"), cost_bound - Decimal(allocated_proceeds) - Decimal(allocated_margin))
    extra_cash_text = _qmoney(extra_cash, rounding=ROUND_CEILING)
    if _free_cash(state) < extra_cash:
        raise CreditReducerError("CREDIT_REDUCER_INSUFFICIENT_REPAYMENT_CASH")
    if order_id in state["orders"]:
        raise CreditReducerError("CREDIT_REDUCER_ORDER_ID_REUSED")
    debt["reserved_quantity"] += quantity
    state["orders"][order_id] = {
        "business_type": "BUY_TO_RETURN", "status": "ACCEPTED",
        "instrument_id": debt["instrument_id"], "debt_id": debt_id,
        "quantity": quantity, "limit_price": limit, "target_date": target_day,
        "decision_at": command["decision_at"], "knowledge_cutoff": command["knowledge_cutoff"],
        "accepted_at": command["accepted_at"],
        "proceeds_reserved": allocated_proceeds, "margin_reserved": allocated_margin,
        "extra_cash_reserved": extra_cash_text,
        "gross_bound": gross_bound, "fee_bound": fee_bound,
        "interest_bound": interest_bound,
    }
    return {"status": "ACCEPTED", "order_id": order_id,
            "business_type": "BUY_TO_RETURN", "debt_id": debt_id,
            "reserved_shares": quantity, "extra_cash_reserved": extra_cash_text,
            "accepted_at": command["accepted_at"]}


def _apply_execute_return(
    state: dict[str, Any], command: dict[str, Any], binding: CreditExecutionBinding,
) -> dict[str, Any]:
    _expect(command, {
        "order_id", "event_record", "observed_at", "observation_cutoff",
    }, "EXECUTE_RETURN")
    order_id = _id(command["order_id"], "order_id")
    order = state["orders"].get(order_id)
    if order is None or order["status"] != "ACCEPTED" or order["business_type"] != "BUY_TO_RETURN":
        raise CreditReducerError("CREDIT_REDUCER_ORDER_NOT_OPEN")
    _require_accepted_order_tail(state, binding)
    event, projection, used = _event_and_projection(
        state, order, command["event_record"], command["observed_at"],
        command["observation_cutoff"], binding,
    )
    if Decimal(projection.fee_amount) > Decimal(order["fee_bound"]):
        raise CreditReducerError("CREDIT_REDUCER_FEE_EXCEEDS_RESERVE")
    debt = state["debts"].get(order["debt_id"])
    if debt is None or debt["status"] != "OPEN" or debt["quantity"] < order["quantity"]:
        raise CreditReducerError("CREDIT_REDUCER_DEBT_NOT_OPEN")
    if order["quantity"] != debt["quantity"]:
        raise CreditReducerError("CREDIT_REDUCER_PARTIAL_RETURN_UNSUPPORTED")
    try:
        accrual, interest = _fee_interest_at(binding, debt, event.target_date)
    except CreditInterestError as exc:
        raise CreditReducerError("CREDIT_REDUCER_INTEREST_INVALID") from exc
    proceeds_alloc = order["proceeds_reserved"]
    margin_alloc = order["margin_reserved"]
    with localcontext(_ARITHMETIC):
        cost = Decimal(projection.gross_amount) + Decimal(projection.fee_amount) + Decimal(interest)
        capacity = Decimal(proceeds_alloc) + Decimal(margin_alloc) + Decimal(order["extra_cash_reserved"])
        if cost > capacity:
            raise CreditReducerError("CREDIT_REDUCER_REPAYMENT_RESERVE_EXCEEDED")
        cash = _qmoney(Decimal(state["cash_balance"]) - cost)
    inventory = state["inventory"][order["instrument_id"]]
    inventory["outstanding"] -= order["quantity"]
    inventory["available"] += order["quantity"]
    debt["reserved_quantity"] -= order["quantity"]
    debt["quantity"] -= order["quantity"]
    with localcontext(_ARITHMETIC):
        debt["restricted_proceeds"] = _qmoney(
            Decimal(debt["restricted_proceeds"]) - Decimal(proceeds_alloc))
        debt["margin_locked"] = _qmoney(Decimal(debt["margin_locked"]) - Decimal(margin_alloc))
    state["cash_balance"] = cash
    order.update({"status": "FILLED", "gross": projection.gross_amount,
                  "fee": projection.fee_amount, "interest_paid": interest,
                  "event_id": event.evidence_id,
                  "event_occurred_at": event.occurred_at,
                  "event_available_at": event.available_at,
                  "observation_cutoff": command["observation_cutoff"],
                  "observed_at": command["observed_at"],
                  "event_capacity": event.executable_quantity,
                  "capacity_key": projection.capacity_key})
    debt["last_return_date"] = event.target_date
    debt["status"] = "CLOSED"
    debt["restricted_proceeds"] = "0.00"
    debt["margin_locked"] = "0.00"
    debt["interest_accrual"] = credit_interest_accrual_to_record(
        accrual, expected_policy_digest=binding.credit_policy_digest,
    )
    state["event_capacity"][projection.capacity_key] = {
        "capacity": event.executable_quantity, "used": used + order["quantity"],
        "event_id": event.evidence_id,
    }
    return {"status": "FILLED", "order_id": order_id,
            "debt_id": order["debt_id"], "quantity": order["quantity"],
            "gross": projection.gross_amount, "fee": projection.fee_amount,
            "interest_paid": interest, "event_id": event.evidence_id,
            "capacity_key": projection.capacity_key,
            "observation_cutoff": command["observation_cutoff"],
            "observed_at": command["observed_at"]}


def _release_order(
    state: dict[str, Any], order: dict[str, Any], status: str,
) -> None:
    if order["business_type"] == "SHORT_SELL":
        inventory = state["inventory"][order["instrument_id"]]
        inventory["reserved"] -= order["quantity"]
        inventory["available"] += order["quantity"]
    else:
        debt = state["debts"].get(order["debt_id"])
        if debt is None or debt["status"] != "OPEN":
            raise CreditReducerError("CREDIT_REDUCER_DEBT_NOT_OPEN")
        debt["reserved_quantity"] -= order["quantity"]
    order["status"] = status


def _apply_terminal(
    state: dict[str, Any], command: dict[str, Any], kind: str,
    binding: CreditExecutionBinding,
) -> dict[str, Any]:
    _expect(command, {"order_id", "reason"} if kind == "CANCEL" else {
        "order_id", "event_record", "reason", "observed_at", "observation_cutoff",
    }, kind)
    order_id = _id(command["order_id"], "order_id")
    order = state["orders"].get(order_id)
    if order is None or order["status"] != "ACCEPTED":
        raise CreditReducerError("CREDIT_REDUCER_ORDER_NOT_OPEN")
    reason = command["reason"]
    if type(reason) is not str or reason not in {"USER_CANCELLED", "LIMIT_NOT_MET"}:
        raise CreditReducerError("CREDIT_REDUCER_TERMINAL_REASON_INVALID")
    if kind == "NO_FILL":
        _require_accepted_order_tail(state, binding)
        if reason != "LIMIT_NOT_MET":
            raise CreditReducerError("CREDIT_REDUCER_NO_FILL_EVIDENCE_REQUIRED")
        try:
            event = credit_execution_event_from_record(command["event_record"], binding)
        except CreditExecutionError as exc:
            raise CreditReducerError("CREDIT_REDUCER_NO_FILL_EVIDENCE_INVALID") from exc
        accepted = _instant(order["accepted_at"], "accepted_at")
        occurred = _instant(event.occurred_at, "occurred_at")
        available = _instant(event.available_at, "available_at")
        cutoff = _instant(command["observation_cutoff"], "observation_cutoff")
        observed = _instant(command["observed_at"], "observed_at")
        latest = max(
            (_instant(candidate["observed_at"], "order.observed_at")
             for candidate in state["orders"].values()
             if "observed_at" in candidate),
            default=None,
        )
        if (event.target_date != order["target_date"]
                or event.instrument_id != order["instrument_id"]
                or not accepted < occurred <= available <= cutoff <= observed
                or any(moment.date().isoformat() != order["target_date"] for moment in (
                    accepted, occurred, available, cutoff, observed,
                ))):
            raise CreditReducerError("CREDIT_REDUCER_OBSERVATION_TIME_INVALID")
        if latest is not None and observed < latest:
            raise CreditReducerError("CREDIT_REDUCER_COMMAND_ORDERING_INVALID")
        capacity_key = credit_execution_capacity_key(event)
        prior_capacity = state["event_capacity"].get(capacity_key)
        if (prior_capacity is not None
                and (prior_capacity["capacity"] != event.executable_quantity
                     or prior_capacity["event_id"] != event.evidence_id)):
            raise CreditReducerError("CREDIT_REDUCER_EVENT_CAPACITY_IDENTITY_MISMATCH")
        hit = (Decimal(event.price) >= Decimal(order["limit_price"])
               if order["business_type"] == "SHORT_SELL"
               else Decimal(event.price) <= Decimal(order["limit_price"]))
        if hit:
            raise CreditReducerError("CREDIT_REDUCER_NO_FILL_CONTRADICTED")
    elif reason != "USER_CANCELLED":
        raise CreditReducerError("CREDIT_REDUCER_CANCEL_REASON_INVALID")
    _release_order(state, order, "NO_FILL" if kind == "NO_FILL" else "CANCELLED")
    details = {"status": order["status"], "order_id": order_id, "reason": reason}
    if kind == "NO_FILL":
        order.update({
            "event_id": event.evidence_id,
            "capacity_key": capacity_key,
            "event_capacity": event.executable_quantity,
            "event_occurred_at": event.occurred_at,
            "event_available_at": event.available_at,
            "observation_cutoff": command["observation_cutoff"],
            "observed_at": command["observed_at"],
        })
        capacity = state["event_capacity"].get(capacity_key)
        if capacity is None:
            state["event_capacity"][capacity_key] = {
                "capacity": event.executable_quantity, "used": 0,
                "event_id": event.evidence_id,
            }
        details.update({
            "event_id": event.evidence_id,
            "capacity_key": capacity_key,
            "event_capacity": event.executable_quantity,
            "observation_cutoff": command["observation_cutoff"],
            "observed_at": command["observed_at"],
        })
    return details


def reduce_credit_short(
    state: object, command: object, binding: CreditExecutionBinding,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Apply exactly one versioned command, returning detached state and receipt."""

    current = _validated_state(state, binding)
    request = _command(command)
    if request.get("schema") != COMMAND_SCHEMA:
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_SCHEMA_INVALID")
    key = _id(request.get("command_key"), "command_key")
    request_digest = hashlib.sha256(
        json.dumps(request, ensure_ascii=True, sort_keys=True,
                   separators=(",", ":"), allow_nan=False).encode("ascii")
    ).hexdigest()
    previous = current["applied_commands"].get(key)
    if previous is not None:
        if previous.get("request_digest") != request_digest:
            raise CreditReducerError("CREDIT_REDUCER_IDEMPOTENCY_CONFLICT")
        return current, _detach_json(previous["receipt"], "CREDIT_REDUCER_RECEIPT_INVALID")
    if request.get("expected_version") != current["version"] or type(request.get("expected_version")) is not int:
        raise CreditReducerError("CREDIT_REDUCER_VERSION_CONFLICT")
    kind = request.get("kind")
    if type(kind) is not str:
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_UNSUPPORTED")
    handlers = {
        "ACCEPT_SHORT": _apply_accept_short,
        "EXECUTE_SHORT": _apply_execute_short,
        "ACCEPT_RETURN": _apply_accept_return,
        "EXECUTE_RETURN": _apply_execute_return,
    }
    if kind in handlers:
        details = handlers[kind](current, request, binding)
    elif kind in {"CANCEL", "NO_FILL"}:
        details = _apply_terminal(current, request, kind, binding)
    else:
        raise CreditReducerError("CREDIT_REDUCER_COMMAND_UNSUPPORTED")
    current["version"] += 1
    receipt = {
        "schema": COMMAND_SCHEMA, "qualification": QUALIFICATION,
        "command_key": key, "request_digest": request_digest,
        "version": current["version"], **details,
    }
    current["applied_commands"][key] = {
        "request_digest": request_digest, "receipt": receipt,
    }
    _validated_state(current, binding)
    return current, receipt


def replay_credit_short_commands(
    genesis: object, command_records: Iterable[object],
    binding: CreditExecutionBinding,
) -> dict[str, Any]:
    """Recompute command receipts from a supplied genesis; hashes alone do not authenticate it."""

    current = _validated_state(genesis, binding)
    try:
        records = list(command_records)
    except (TypeError, ValueError) as exc:
        raise CreditReducerError("CREDIT_REDUCER_HISTORY_INVALID") from exc
    if len(records) > 1_000_000:
        raise CreditReducerError("CREDIT_REDUCER_HISTORY_TOO_LARGE")
    for record in records:
        if type(record) is not dict or set(record) != {"command", "receipt"}:
            raise CreditReducerError("CREDIT_REDUCER_HISTORY_INVALID")
        before = current
        current, receipt = reduce_credit_short(current, record["command"], binding)
        expected_receipt = _detach_json(
            record["receipt"], "CREDIT_REDUCER_HISTORY_INVALID",
        )
        if json.dumps(receipt, sort_keys=True, separators=(",", ":")) != json.dumps(
            expected_receipt, sort_keys=True, separators=(",", ":"),
        ):
            raise CreditReducerError("CREDIT_REDUCER_RECEIPT_REPLAY_MISMATCH")
        if current["version"] != before["version"] + 1:
            raise CreditReducerError("CREDIT_REDUCER_VERSION_REPLAY_INVALID")
    return current


__all__ = [
    "COMMAND_SCHEMA", "STATE_SCHEMA", "CreditReducerError",
    "initial_credit_short_state", "reduce_credit_short",
    "replay_credit_short_commands",
]
