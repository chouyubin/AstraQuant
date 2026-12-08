"""Bounded read-only projections of the original Session close plans."""
from __future__ import annotations

import hashlib
import re

from aq_next.persistence.ledger import canonical


SCHEMA = "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1"
_PROGRESS = (
    "submitted_quantity", "filled_quantity", "pending_fill_quantity",
    "terminal_without_fill_quantity", "residual_quantity",
)


def _code(error, default):
    value = getattr(error, "code", None)
    if value is None and len(getattr(error, "args", ())) == 1:
        value = error.args[0]
    return value if type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", value) else default


def _quantity(value):
    if type(value) is not int or value < 0:
        raise ValueError("CLOSE_AVAILABLE_PLAN_INVALID")
    return value


def _summary(plan):
    items = plan.get("items")
    if plan.get("schema") != "AQN-CLOSE-AVAILABLE/1" or type(items) is not list:
        raise ValueError("CLOSE_AVAILABLE_PLAN_INVALID")
    instruments = []
    held = planned = 0
    for item in items:
        if (type(item) is not dict or type(item.get("instrument_id")) is not str
                or not item["instrument_id"] or len(item["instrument_id"]) > 128):
            raise ValueError("CLOSE_AVAILABLE_PLAN_INVALID")
        held += _quantity(item.get("held_quantity"))
        planned += _quantity(item.get("planned_quantity"))
        if len(instruments) < 8:
            instruments.append(item["instrument_id"])
    return {
        "instrument_count": len(items), "instruments": instruments,
        "instruments_truncated": len(items) > len(instruments),
        "initial_held_quantity": held, "planned_quantity": planned,
        **{name: None for name in _PROGRESS},
        # Plans predate fee previews; do not infer zero or reprice history.
        "estimated_fee_total": None,
    }


def _project(row, account_id, session_id, result_reader):
    item = {
        "sequence": row["sequence"], "command_key": row.get("command_key"),
        "record_status": row["record_status"], "status": "UNKNOWN",
        "completion_state": None, "current_result_available": False,
        "ledger_version": None, "requires_new_preview": None,
        "read_only": True,
        "result_locator": ({"command_key": row["command_key"]}
                           if row.get("command_key") is not None else None),
        "summary": None, "error_code": row.get("error_code"),
    }
    state = None
    if row["record_status"] == "VALID":
        plan = row["plan"]
        try:
            if plan.get("account_id") != account_id or plan.get("command_key") != item["command_key"]:
                raise ValueError("CLOSE_AVAILABLE_PLAN_BINDING_INVALID")
            item["summary"] = _summary(plan)
        except (ValueError, TypeError, KeyError) as exc:
            item.update(record_status="CORRUPT", error_code=_code(exc, "CLOSE_AVAILABLE_PLAN_INVALID"))
        else:
            command_key = item["command_key"]
            if len(command_key) > 256 or not command_key.strip() or any(ord(char) < 0x20 for char in command_key):
                # Preserve valid historical plans without pretending their
                # keys are accepted by the current exact-detail endpoint.
                item["error_code"] = "CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED"
            elif result_reader is None:
                item["error_code"] = "CURRENT_RESULT_UNAVAILABLE"
            else:
                try:
                    result = result_reader(plan)
                    if (type(result) is not dict or result.get("schema") != "AQN-CLOSE-AVAILABLE-RESULT/1"
                            or result.get("command_key") != item["command_key"]
                            or result.get("account_id") != account_id
                            or type(result.get("items")) is not list
                            or result.get("status") not in {"SUBMITTED", "PARTIAL", "NO_AVAILABLE", "RECOVERY_REQUIRED", "UNKNOWN"}):
                        raise ValueError("CLOSE_AVAILABLE_RESULT_BINDING_INVALID")
                    uncertain = result["status"] in {"RECOVERY_REQUIRED", "UNKNOWN"}
                    progress = {name: None if uncertain else sum(_quantity(part.get(name)) for part in result["items"])
                                for name in _PROGRESS}
                    version = _quantity(result.get("ledger_version"))
                    # Stable notification identity excludes unrelated Ledger
                    # versions and current holdings outside this frozen batch.
                    state = [{
                        key: part.get(key) for key in (
                            "instrument_id", "planned_quantity", *_PROGRESS,
                            "residual_reasons", "order_states",
                        )
                    } for part in result["items"]]
                    item["summary"].update(progress)
                    item.update(
                        status=result["status"], completion_state=result.get("completion_state"),
                        current_result_available=True, ledger_version=version,
                        requires_new_preview=result.get("requires_new_preview"),
                        error_code=result.get("error_code") or ("CLOSE_AVAILABLE_RESULT_UNKNOWN" if uncertain else None),
                    )
                except Exception as exc:
                    item["error_code"] = _code(exc, "CLOSE_AVAILABLE_RESULT_UNAVAILABLE")
    item["state_digest"] = hashlib.sha256(canonical({
        "account_id": account_id, "command_key": item["command_key"],
        "session_id": session_id, "sequence": item["sequence"],
        "record_status": item["record_status"], "status": item["status"],
        "completion_state": item["completion_state"],
        "current_result_available": item["current_result_available"],
        "requires_new_preview": item["requires_new_preview"],
        "summary": item["summary"], "error_code": item["error_code"], "progress": state,
    }).encode("utf-8")).hexdigest()
    attention = None if state is None else [{
        "instrument_id": part["instrument_id"],
        "residual_quantity": part["residual_quantity"],
        "residual_reasons": part["residual_reasons"],
        "terminal_without_fill_quantity": part["terminal_without_fill_quantity"],
        "order_states": [order for order in (part["order_states"] or [])
                         if order.get("state") not in {"ACCEPTED", "PARTIALLY_FILLED", "FILLED"}],
    } for part in state]
    item["attention_digest"] = hashlib.sha256(canonical({
        "account_id": account_id, "command_key": item["command_key"],
        "session_id": session_id, "sequence": item["sequence"],
        "record_status": item["record_status"], "status": item["status"],
        # Ordinary fills, including the last fill, are progress rather than a
        # fresh intervention. Recovery and terminal unfilled quantities remain
        # attention-bearing facts below.
        "completion_state": ("RECOVERY_REQUIRED" if item["completion_state"] == "RECOVERY_REQUIRED" else None),
        "current_result_available": item["current_result_available"],
        "requires_new_preview": item["requires_new_preview"],
        "error_code": item["error_code"], "attention": attention,
    }).encode("utf-8")).hexdigest()
    return item


def list_close_available_results_from_session(session_store, *, cursor=None, limit=20, result_reader=None):
    """Read a bounded page; an optional original Runtime reader adds current state.

    Constructing the original Session owner is sufficient for cold discovery.
    This function never opens, prepares, repairs or resumes a financial Runtime.
    """
    page = session_store.list_close_available_plans(cursor=cursor, limit=limit)
    return {
        "schema": SCHEMA, "account_id": page["account_id"], "session_id": page["session_id"],
        "read_only": True, "order": "SEQUENCE_DESC",
        "through": page["through"], "financial_state_scope": "CURRENT_READ_NOT_CUT_SNAPSHOT",
        "items": [_project(row, page["account_id"], page["session_id"], result_reader) for row in page["items"]],
        "next_cursor": page["next_cursor"], "limit": page["limit"],
        "scanned_count": page["scanned_count"], "scan_limit": page["scan_limit"],
    }


__all__ = ["SCHEMA", "list_close_available_results_from_session"]
