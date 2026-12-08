"""Read exact registered exit versions for the current original held book.

This module proves DATA linkage only. A caller must still enter the original
App/Session, consumed-preset, Source, clock and financial admission fences.
No read creates an archive, binds a policy, or authorizes an order.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib

from aq_next.daily_scope_exit import resolve_daily_scope_held_exit_contexts
from aq_next.daily_scope_exit_archive import (
    describe_daily_held_exit_binding, read_daily_held_exit_binding,
)
from aq_next.daily_scope_exit_preparation import (
    EXIT_BIND_COMMAND_PREFIX, build_daily_held_exit_version_drafts,
)
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.persistence.ledger import canonical


class DailyScopeHeldExitSelectionError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeHeldExitSelection:
    held_context: object
    current_risk_policy: PaperDefaultPolicy
    bindings: tuple


def resolve_registered_daily_held_exit_bindings(
    *, ledger, scheduler, snapshot_store, root_spec, reading, current_risk_policy,
):
    """Re-select current versions using original book/head and BIND receipts."""
    held = resolve_daily_scope_held_exit_contexts(
        ledger=ledger, scheduler=scheduler, snapshot_store=snapshot_store,
        root_spec=root_spec, reading=reading,
    )
    scope = held.account_context.scope
    risk = current_risk_policy
    state = ledger.snapshot()
    if (type(risk) is not PaperDefaultPolicy
            or ledger.policies.get(risk.policy_id) is not risk
            or state["policy_bindings"].get(risk.policy_id) != canonical(risk.manifest())
            or tuple(ledger.calendars.get(scope.calendar_id, ())) != scope.trading_days
            or state["calendar_bindings"].get(scope.calendar_id) != list(scope.trading_days)):
        raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_CURRENT_RISK_UNBOUND")
    bindings = []
    for version in build_daily_held_exit_version_drafts(
        root_spec=root_spec, held_context=held, current_risk_policy=risk,
    ):
        identity = describe_daily_held_exit_binding(
            account_id=root_spec.account_id,
            configuration_digest=root_spec.account_configuration_digest,
            scope_id=scope.scope_id, origin_order_ids=version.origin_order_ids,
            execution_policy=version.policy, trading_days=scope.trading_days,
        )
        policy = ledger.policies.get(version.policy.policy_id)
        policy_raw = canonical(version.policy.manifest())
        if (type(policy) is not PaperDefaultPolicy
                or canonical(policy.manifest()) != policy_raw
                or state["policy_bindings"].get(policy.policy_id) != policy_raw):
            raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_UNBOUND")
        archived = read_daily_held_exit_binding(
            snapshot_store, identity.binding_id,
            expected_account_id=root_spec.account_id,
            expected_configuration_digest=root_spec.account_configuration_digest,
        )
        if (archived != identity or canonical(archived.policy.manifest()) != policy_raw):
            raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_ARCHIVE_MISMATCH")
        key = EXIT_BIND_COMMAND_PREFIX + identity.binding_id.removeprefix("daily-held-exit-binding-")
        receipt = ledger.command_receipt(key)
        request = receipt.get("request")
        result = receipt.get("result")
        expected_payload = {
            "action": "BIND_EXECUTION_POLICY", "policy_id": policy.policy_id,
            "calendar_id": scope.calendar_id,
            "policy_digest": hashlib.sha256(policy_raw.encode("utf-8")).hexdigest(),
            "calendar_days": list(scope.trading_days),
        }
        if (receipt.get("status") != "COMMITTED"
                or receipt.get("action") != "BIND_EXECUTION_POLICY"
                or type(request) is not dict or request.get("payload") != expected_payload
                or type(request.get("expected_version")) is not int
                or type(result) is not dict or result.get("status") != "BOUND"
                or result.get("policy_id") != policy.policy_id
                or result.get("calendar_id") != scope.calendar_id
                or type(result.get("version")) is not int
                or result["version"] != request["expected_version"] + 1
                or result["version"] > state["version"]):
            raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_BIND_MISMATCH")
        facts = ledger.event_facts(command_key=key)
        rows = facts.get("rows") if type(facts) is dict else None
        if type(rows) is not list or len(rows) != 1:
            raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_BIND_MISMATCH")
        body = rows[0].get("body") if type(rows[0]) is dict else None
        details = body.get("details") if type(body) is dict else None
        command = details.get("command") if type(details) is dict else None
        if (type(body) is not dict or body.get("action") != "BIND_EXECUTION_POLICY"
                or body.get("version") != result["version"]
                or type(command) is not dict or command.get("key") != key
                or command.get("body") != canonical(request)
                or command.get("result") != canonical(result)
                or details.get("payload") != expected_payload):
            raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_BIND_MISMATCH")
        bindings.append(archived)
    if (state["version"] != held.ledger_version
            or hashlib.sha256(canonical(state).encode("utf-8")).hexdigest() != held.ledger_state_digest
            or canonical(ledger.snapshot()) != canonical(state)
            or scheduler._read_verified()["head"] != held.scheduler_head):
        raise DailyScopeHeldExitSelectionError("DAILY_HELD_EXIT_VERSION_SELECTION_CHANGED")
    return DailyScopeHeldExitSelection(held, risk, tuple(bindings))
