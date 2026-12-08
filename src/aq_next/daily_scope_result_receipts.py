"""Pure proof checks for an original daily result's financial receipt chain.

This module consumes facts already read and verified by the original Runtime,
Session, Coordinator and Ledger owners. It creates no capability and performs
no I/O.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import hashlib
import json
import re


_HEX = re.compile(r"[0-9a-f]{64}\Z")
class DailyScopeResultReceiptError(ValueError):
    """Stable refusal for a changed or incomplete result receipt chain."""

    def __init__(self, code: str = "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT") -> None:
        self.code = code
        super().__init__(code)


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _require(condition: bool) -> None:
    if not condition:
        raise DailyScopeResultReceiptError()


def _accepted_clock_advance_matches(initial_book, current_book, acceptance) -> bool:
    """Bind the post-acceptance clock state to its verified Session anchor."""
    from aq_next.persistence.ledger import anchor_state

    try:
        receipt = acceptance.get("receipt")
        state_hash = acceptance.get("ledger_state_hash")
        lower_text = current_book.get("last_clock_lower")
        upper_text = current_book.get("last_clock_upper")
        if (not isinstance(receipt, Mapping)
                or type(state_hash) is not str or _HEX.fullmatch(state_hash) is None
                or type(lower_text) is not str or type(upper_text) is not str
                or receipt.get("durable_at_upper") != upper_text):
            return False
        lower = datetime.fromisoformat(lower_text)
        upper = datetime.fromisoformat(upper_text)
        if (lower.tzinfo is None or lower.utcoffset() is None
                or upper.tzinfo is None or upper.utcoffset() is None
                or lower > upper):
            return False
        for field, current in (("last_clock_lower", lower), ("last_clock_upper", upper)):
            previous_text = initial_book.get(field)
            if previous_text is not None:
                previous = datetime.fromisoformat(previous_text)
                if previous.tzinfo is None or previous.utcoffset() is None or current < previous:
                    return False
        expected_unknown = initial_book.get("clock_upper_history_unknown")
        if "last_clock_lower" in initial_book and "last_clock_upper" not in initial_book:
            expected_unknown = True
        if ("clock_upper_history_unknown" in initial_book
                or ("last_clock_lower" in initial_book and "last_clock_upper" not in initial_book)):
            if current_book.get("clock_upper_history_unknown") is not expected_unknown:
                return False
        elif "clock_upper_history_unknown" in current_book:
            return False
        return hashlib.sha256(
            _canonical(anchor_state(dict(current_book))).encode("utf-8")
        ).hexdigest() == state_hash
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return False


def _context_identity(context: Mapping[str, object]) -> tuple[object, ...]:
    fields = (
        "schema_id", "task_key", "schedule_id", "manifest_version",
        "manifest_digest", "scope_id", "daily_scope_binding_json",
        "root_configuration_digest", "business_symbols", "task_clock_identity",
        "scheduler_head",
    )
    return tuple(context.get(name) for name in fields)


def _instrument_symbol(instrument_id: object) -> str | None:
    if type(instrument_id) is not str:
        return None
    match = re.fullmatch(r"CN\.(SH|SZ|BJ)\.([0-9]{6})", instrument_id)
    return f"{match.group(2)}.{match.group(1)}" if match else None


def validate_daily_scope_result_receipts(
    *,
    initial_book: Mapping[str, object],
    current_book: Mapping[str, object],
    original_context: Mapping[str, object],
    current_context: Mapping[str, object],
    result_id: str,
    result_task_id: str,
    result_ledger_version: int,
    intents: tuple[Mapping[str, object], ...],
    acceptances: tuple[Mapping[str, object], ...],
    preparations: tuple[Mapping[str, object], ...] | None = None,
) -> None:
    """Verify the original result's financial facts in persisted chronology.

    The immutable model intent order is only a membership map. When
    ``preparations`` is supplied, both it and ``acceptances`` carry Session
    sequence numbers and are checked as one chronology. Preparations without
    an acceptance do not advance the financial version.
    """
    _require(
        isinstance(initial_book, Mapping)
        and isinstance(current_book, Mapping)
        and isinstance(original_context, Mapping)
        and isinstance(current_context, Mapping)
        and type(result_id) is str and _HEX.fullmatch(result_id) is not None
        and type(result_task_id) is str and result_task_id
        and type(result_ledger_version) is int and result_ledger_version >= 0
        and type(intents) is tuple and type(acceptances) is tuple
        and len(acceptances) <= len(intents)
        and (preparations is None or (
            type(preparations) is tuple and len(preparations) <= len(intents)
        ))
    )

    initial_version = initial_book.get("version")
    current_version = current_book.get("version")
    _require(
        type(initial_version) is int and type(current_version) is int
        and initial_version >= result_ledger_version
        and current_version >= initial_version
        and initial_book.get("account_id") == current_book.get("account_id")
        and original_context.get("task_key") == result_task_id
        and current_context.get("task_key") == result_task_id
        and original_context.get("ledger_version") == initial_version
        and current_context.get("ledger_version") == current_version
        and original_context.get("ledger_state_digest") == _digest(dict(initial_book))
        and current_context.get("ledger_state_digest") == _digest(dict(current_book))
        and _context_identity(original_context) == _context_identity(current_context)
    )

    business_symbols = original_context.get("business_symbols")
    read_symbols = original_context.get("read_symbols")
    held_ids = original_context.get("held_instrument_ids")
    old_live = original_context.get("live_order_instruments")
    current_live = current_context.get("live_order_instruments")
    _require(
        type(business_symbols) is list and business_symbols
        and type(read_symbols) is list and read_symbols
        and type(held_ids) is list and type(old_live) is list
        and type(current_live) is list
        and current_context.get("read_symbols") == read_symbols
        and current_context.get("held_instrument_ids") == held_ids
        and set(business_symbols).issubset(set(read_symbols))
    )

    intent_by_id: dict[str, str] = {}
    for intent in intents:
        _require(isinstance(intent, Mapping))
        instrument_id = intent.get("instrument_id")
        action = intent.get("action")
        symbol = _instrument_symbol(instrument_id)
        _require(
            symbol is not None and symbol in business_symbols
            and type(action) is str and action in {"ADD", "BUY", "EXIT", "HOLD", "REDUCE"}
        )
        _require(instrument_id not in intent_by_id)
        intent_by_id[instrument_id] = action

    ordered_acceptances = list(acceptances)
    chronology_end_version = None
    if preparations is not None:
        preparation_by_id = {}
        events = []
        session_sequences = set()
        for preparation in preparations:
            _require(isinstance(preparation, Mapping))
            instrument_id = preparation.get("instrument_id")
            sequence = preparation.get("session_sequence")
            expected_version = preparation.get("expected_version")
            _require(
                preparation.get("result_id") == result_id
                and type(instrument_id) is str and instrument_id in intent_by_id
                and instrument_id not in preparation_by_id
                and type(sequence) is int and sequence > 0
                and sequence not in session_sequences
                and type(expected_version) is int
                and type(preparation.get("acceptance_request")) is str
                and _HEX.fullmatch(preparation["acceptance_request"]) is not None
                and type(preparation.get("research_binding_hash")) is str
                and _HEX.fullmatch(preparation["research_binding_hash"]) is not None
                and type(preparation.get("prepared_binding_hash")) is str
                and _HEX.fullmatch(preparation["prepared_binding_hash"]) is not None
                and all(type(preparation.get(name)) is str and preparation[name]
                        for name in ("target_date", "policy_id", "calendar_id"))
            )
            preparation_by_id[instrument_id] = preparation
            session_sequences.add(sequence)
            events.append((sequence, "PREPARED", preparation))

        accepted_by_id = {}
        for fact in acceptances:
            _require(isinstance(fact, Mapping))
            instrument_id = fact.get("instrument_id")
            preparation = preparation_by_id.get(instrument_id)
            sequence = fact.get("session_sequence")
            prepared_sequence = fact.get("prepared_sequence")
            _require(
                fact.get("result_id") == result_id
                and type(instrument_id) is str and instrument_id in intent_by_id
                and fact.get("intent_action") == intent_by_id.get(instrument_id)
                and instrument_id not in accepted_by_id
                and preparation is not None
                and type(sequence) is int and sequence > 0
                and sequence not in session_sequences
                and type(prepared_sequence) is int
                and prepared_sequence == preparation.get("session_sequence")
                and sequence > prepared_sequence
                and fact.get("prepared_binding_hash")
                    == preparation.get("prepared_binding_hash")
                and fact.get("acceptance_request")
                    == preparation.get("acceptance_request")
                and fact.get("research_binding_hash")
                    == preparation.get("research_binding_hash")
                and fact.get("expected_version")
                    == preparation.get("expected_version")
            )
            accepted_by_id[instrument_id] = fact
            session_sequences.add(sequence)
            events.append((sequence, "ACCEPTANCE", fact))

        event_version = result_ledger_version
        prepared_seen = set()
        for _sequence, kind, fact in sorted(events, key=lambda item: item[0]):
            instrument_id = fact["instrument_id"]
            if kind == "PREPARED":
                _require(fact["expected_version"] == event_version)
                prepared_seen.add(instrument_id)
                continue
            _require(
                instrument_id in prepared_seen
                and fact.get("expected_version") == event_version
            )
            receipt = fact.get("receipt")
            _require(isinstance(receipt, Mapping))
            state = receipt.get("state")
            command_version = fact.get("command_version")
            if state == "ACCEPTED":
                _require(
                    type(command_version) is int
                    and command_version == event_version + 1
                    and receipt.get("version") == command_version
                )
                event_version = command_version
            elif state in {"HOLD", "NO_ORDER"}:
                _require(command_version is None)
            else:
                _require(False)
        chronology_end_version = event_version
        ordered_acceptances.sort(key=lambda fact: fact["session_sequence"])

    initial_orders = initial_book.get("orders")
    current_orders = current_book.get("orders")
    _require(isinstance(initial_orders, Mapping) and isinstance(current_orders, Mapping))
    _require(all(current_orders.get(key) == value for key, value in initial_orders.items()))

    accepted_order_ids: list[str] = []
    accepted_order_symbols: list[dict[str, str]] = []
    running_version = result_ledger_version
    result_order_count_at_start = 0
    for fact in ordered_acceptances:
        _require(isinstance(fact, Mapping))
        instrument_id = fact.get("instrument_id")
        action = intent_by_id.get(instrument_id)
        _require(type(instrument_id) is str and action is not None)
        receipt = fact.get("receipt")
        verified_receipt = fact.get("verified_receipt")
        receipt_hash = fact.get("receipt_hash")
        _require(
            fact.get("result_id") == result_id
            and fact.get("instrument_id") == instrument_id
            and fact.get("intent_action") == action
            and type(fact.get("acceptance_request")) is str
            and _HEX.fullmatch(fact["acceptance_request"]) is not None
            and type(fact.get("research_binding_hash")) is str
            and _HEX.fullmatch(fact["research_binding_hash"]) is not None
            and type(fact.get("prepared_binding_hash")) is str
            and _HEX.fullmatch(fact["prepared_binding_hash"]) is not None
            and isinstance(receipt, Mapping)
            and isinstance(verified_receipt, Mapping)
            and dict(receipt) == dict(verified_receipt)
            and type(receipt_hash) is str and receipt_hash == _digest(dict(receipt))
            and fact.get("expected_version") == running_version
        )

        state = receipt.get("state")
        command_version = fact.get("command_version")
        if state == "ACCEPTED":
            order_id = receipt.get("order_id")
            _require(
                type(command_version) is int
                and command_version == running_version + 1
                and receipt.get("version") == command_version
                and type(order_id) is str and order_id
            )
            command_key = "intent-" + hashlib.sha256(
                (result_task_id + ":" + instrument_id).encode("utf-8")
            ).hexdigest()
            expected_order_id = "O-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()[:24]
            _require(order_id == expected_order_id and order_id not in accepted_order_ids)
            order = current_orders.get(order_id)
            _require(
                isinstance(order, Mapping)
                and isinstance(order.get("terms"), Mapping)
                and order["terms"].get("instrument_id") == instrument_id
                and order.get("state") == "ACCEPTED"
            )
            progress = order.get("fill_progress")
            if progress is not None:
                _require(
                    isinstance(progress, Mapping)
                    and progress.get("filled_quantity") == 0
                    and progress.get("fills") in (None, [])
                )
            accepted_order_ids.append(order_id)
            accepted_order_symbols.append({"order_id": order_id, "instrument_id": instrument_id})
            running_version = command_version
            if command_version <= initial_version:
                result_order_count_at_start += 1
        else:
            _require(command_version is None)
            if state == "HOLD":
                _require(
                    set(receipt) == {"state", "reason", "orders_created"}
                    and type(receipt.get("reason")) is str
                    and receipt.get("orders_created") == 0
                )
            elif state == "NO_ORDER":
                _require(
                    type(receipt.get("reason")) is str
                    and receipt.get("orders_created") == 0
                    and "order_id" not in receipt and "version" not in receipt
                )
            else:
                _require(False)

    _require(
        initial_version == result_ledger_version + result_order_count_at_start
        and current_version == initial_version + sum(
            1 for fact in acceptances
            if fact.get("receipt", {}).get("state") == "ACCEPTED"
            and fact.get("command_version", -1) > initial_version
        )
    )
    if chronology_end_version is not None:
        _require(chronology_end_version == current_version)

    added_order_ids = set(current_orders) - set(initial_orders)
    new_receipt_ids = {
        fact["receipt"]["order_id"]
        for fact in acceptances
        if fact.get("receipt", {}).get("state") == "ACCEPTED"
        and fact.get("command_version", -1) > initial_version
    }
    _require(added_order_ids == new_receipt_ids)
    _require(
        all(current_orders[key] == initial_orders[key] for key in initial_orders)
        and all(key in current_orders and key not in initial_orders for key in new_receipt_ids)
    )

    initial_live_map = {
        item.get("order_id"): item.get("instrument_id")
        for item in old_live if isinstance(item, Mapping)
    }
    current_live_map = {
        item.get("order_id"): item.get("instrument_id")
        for item in current_live if isinstance(item, Mapping)
    }
    expected_live_map = dict(initial_live_map)
    for fact in acceptances:
        if (fact.get("receipt", {}).get("state") == "ACCEPTED"
                and fact.get("command_version", -1) > initial_version):
            expected_live_map[fact["receipt"]["order_id"]] = fact["instrument_id"]
    _require(current_live_map == expected_live_map)

    clock_fields = {"last_clock_lower", "last_clock_upper", "clock_upper_history_unknown"}
    clock_changed = any(
        (key in initial_book) != (key in current_book)
        or initial_book.get(key) != current_book.get(key)
        for key in clock_fields
    )
    if clock_changed:
        post_initial_acceptances = [
            fact for fact in ordered_acceptances
            if fact.get("receipt", {}).get("state") == "ACCEPTED"
            and type(fact.get("command_version")) is int
            and fact["command_version"] > initial_version
        ]
        _require(bool(post_initial_acceptances))
        _require(_accepted_clock_advance_matches(
            initial_book, current_book, post_initial_acceptances[-1],
        ))

    stable_initial = {
        key: value for key, value in initial_book.items()
        if key not in {"version", "orders", "available_cash", *clock_fields}
    }
    stable_current = {
        key: value for key, value in current_book.items()
        if key not in {"version", "orders", "available_cash", *clock_fields}
    }
    _require(_canonical(stable_initial) == _canonical(stable_current))


__all__ = [
    "DailyScopeResultReceiptError",
    "validate_daily_scope_result_receipts",
]
