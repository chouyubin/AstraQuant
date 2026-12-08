"""Read-only proof that a confirmed close batch explains Ledger changes.

The original Ledger verifies its command/audit chain. This projection only
restricts which already-verified commands may continue the frozen batch.
"""
from __future__ import annotations

import hashlib
import json

from aq_next.execution.close_available import (
    CloseAvailableError, flatten_children, ledger_command_key, read_exact_manual_proof,
)
from aq_next.persistence.ledger import anchor_state, canonical


def continuation_state(runtime, record):
    plan = record["plan"]
    initial = record["initial_snapshot"]
    raw = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    accepted = {}
    for child in flatten_children(plan):
        proof = read_exact_manual_proof(raw, child, plan)
        if proof is not None:
            accepted[ledger_command_key(child["command_key"])] = proof

    ledger = runtime._ledger
    with ledger._read_connection() as db:
        db.execute("BEGIN")
        state = ledger._load(db)
        current = ledger._snapshot_projection(db, state)
        events = [json.loads(row[0]) for row in db.execute("SELECT body FROM audit ORDER BY seq")]

    initial_hash = hashlib.sha256(canonical(anchor_state(initial)).encode()).hexdigest()
    anchors = [index for index, event in enumerate(events)
               if event.get("version") == initial["version"]
               and event.get("state_hash") == initial_hash]
    if not anchors or current.get("account_id") != initial.get("account_id"):
        raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
    prior_version = initial["version"]
    known_keys = set()
    known_orders = set()
    for event in events[anchors[-1] + 1:]:
        details = event.get("details", {})
        command = details.get("command")
        if event.get("action") == "PRECOMMIT_CLOCK_OBSERVATION":
            if details.get("key") not in known_keys or event.get("version") != prior_version:
                raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
            continue
        if not isinstance(command, dict):
            raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
        key = command.get("key")
        request = json.loads(command["body"])
        result = json.loads(command["result"])
        payload = request.get("payload", {})
        action = payload.get("action")
        if event.get("action") == "DURABILITY_OBSERVATION":
            if (key not in known_keys or event.get("version") != prior_version
                    or result.get("timing_status") != "VERIFIED"):
                raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
            continue
        if (event.get("version") != prior_version + 1
                or request.get("expected_version") != prior_version
                or result.get("version") != prior_version + 1):
            raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
        if action == "ACCEPT" and key in accepted:
            proof = accepted[key]
            if (proof["expected_version"] != prior_version
                    or proof["receipt"].get("order_id") != result.get("order_id")):
                raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
            known_orders.add(result["order_id"])
        elif action in {"CONFIRM", "CONFIRM_PHASE_V2", "EXPIRE_UNFILLED"}:
            if payload.get("order_id") not in known_orders:
                raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
        else:
            # New lots, other orders, controls and replacements require a fresh
            # user-visible preview, even if their net account effect is zero.
            raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
        known_keys.add(key)
        prior_version = event["version"]
    if prior_version != current.get("version"):
        raise CloseAvailableError("CLOSE_AVAILABLE_PREVIEW_STALE")
    return current
