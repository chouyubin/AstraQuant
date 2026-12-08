"""Read-only selection for one committed /11 held-exit Paper order.

The original order resolver proves the SELL receipt, policy and calendar
before entering this module.  This module then requires the exact original
BIND command and content-addressed inert archive, proves every parent BUY
through the original /10 resolver and validated Ledger fill history, and
rebuilds the archived policy.  The archive never grants Source or execution
authority.
"""
from __future__ import annotations

import hashlib
import json
import re

from aq_next.daily_scope_exit_archive import (
    DailyScopeExitArchiveError,
    read_daily_held_exit_binding,
)
from aq_next.daily_scope_lineage import DailyScopeVersion
from aq_next.daily_scope_order import (
    DailyScopeOrderContext,
    DailyScopeOrderContextError,
    _instrument_symbol,
    resolve_daily_scope_order_context,
)
from aq_next.daily_scope_spec import _source_ids
from aq_next.data.paper_daily_order_facts import _terms_from_order
from aq_next.execution.daily_held_exit import (
    build_daily_held_exit_policy,
    daily_held_exit_capability,
)
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.persistence.ledger import (
    LedgerError,
    canonical,
    canonical_instrument_identity,
)
from aq_next.daily_scope_session import _bind_command_events


_EXIT_BIND_PREFIX = "daily-held-exit-bind-"
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_POLICY_GROUP_OMIT = frozenset({
    "policy_id", "rules", "max_cash_fraction", "listing_age_policy",
    "minimum_listing_calendar_months", "daily_held_exit_only",
})


def _refuse(code: str, detail: str = "") -> DailyScopeOrderContextError:
    return DailyScopeOrderContextError(code, detail)


def _original_policy_group(policy: PaperDefaultPolicy) -> str:
    manifest = policy.manifest()
    if manifest.get("implementation") != "paper-default-policy/10":
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_INVALID")
    group = json.loads(canonical(manifest))
    for field in _POLICY_GROUP_OMIT:
        group.pop(field, None)
    return canonical(group)


def _verify_bind_event(ledger, *, sequence: int, key: str):
    try:
        receipt = ledger.command_receipt(key)
        facts = ledger.event_facts(command_key=key)
    except (LedgerError, OSError, ValueError) as exc:
        raise _refuse("DAILY_SCOPE_EXIT_BIND_RECEIPT_UNAVAILABLE") from exc
    rows = facts.get("rows") if type(facts) is dict else None
    if (
        type(receipt) is not dict
        or receipt.get("status") != "COMMITTED"
        or receipt.get("action") != "BIND_EXECUTION_POLICY"
        or type(receipt.get("request")) is not dict
        or type(receipt.get("result")) is not dict
        or type(rows) is not list
        or len(rows) != 1
        or type(rows[0]) is not dict
        or rows[0].get("seq") != sequence
    ):
        raise _refuse("DAILY_SCOPE_EXIT_BIND_RECEIPT_INVALID")

    request = receipt["request"]
    result = receipt["result"]
    payload = request.get("payload")
    expected_version = request.get("expected_version")
    event = rows[0].get("body")
    details = event.get("details") if type(event) is dict else None
    command = details.get("command") if type(details) is dict else None
    if (
        set(request) != {"payload", "expected_version"}
        or type(payload) is not dict
        or set(payload) != {
            "action", "policy_id", "calendar_id", "policy_digest", "calendar_days",
        }
        or payload.get("action") != "BIND_EXECUTION_POLICY"
        or type(expected_version) is not int
        or expected_version < 0
        or set(result) != {"status", "policy_id", "calendar_id", "version"}
        or result.get("status") != "BOUND"
        or type(result.get("version")) is not int
        or result["version"] != expected_version + 1
        or type(event) is not dict
        or event.get("action") != "BIND_EXECUTION_POLICY"
        or event.get("version") != result["version"]
        or type(details) is not dict
        or canonical(details.get("payload")) != canonical(payload)
        or type(command) is not dict
        or command.get("key") != key
        or command.get("body") != canonical(request)
        or command.get("result") != canonical(result)
    ):
        raise _refuse("DAILY_SCOPE_EXIT_BIND_RECEIPT_MISMATCH")
    return payload, result


def _committed_archive_id(
    *, ledger, state, policy, manifest, calendar_id, trading_days,
):
    digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
    expected_payload = {
        "action": "BIND_EXECUTION_POLICY",
        "policy_id": policy.policy_id,
        "calendar_id": calendar_id,
        "policy_digest": digest,
        "calendar_days": list(trading_days),
    }
    if (
        state.get("policy_bindings", {}).get(policy.policy_id) != canonical(manifest)
        or state.get("calendar_bindings", {}).get(calendar_id) != list(trading_days)
    ):
        raise _refuse("DAILY_SCOPE_EXIT_POLICY_CALENDAR_UNBOUND")
    try:
        events = _bind_command_events(ledger)
    except Exception as exc:
        raise _refuse("DAILY_SCOPE_EXIT_BIND_AUDIT_UNAVAILABLE") from exc

    matches = []
    for sequence, key in events:
        if not key.startswith(_EXIT_BIND_PREFIX):
            continue
        suffix = key[len(_EXIT_BIND_PREFIX):]
        if _HEX64.fullmatch(suffix) is None:
            continue
        payload, result = _verify_bind_event(ledger, sequence=sequence, key=key)
        if payload.get("policy_id") != policy.policy_id:
            continue
        if payload != expected_payload:
            continue
        if (
            result.get("policy_id") != policy.policy_id
            or result.get("calendar_id") != calendar_id
        ):
            raise _refuse("DAILY_SCOPE_EXIT_BIND_RECEIPT_MISMATCH")
        matches.append("daily-held-exit-binding-" + suffix)

    if not matches:
        raise _refuse("DAILY_SCOPE_EXIT_BIND_MISSING")
    if len(matches) != 1:
        raise _refuse("DAILY_SCOPE_EXIT_BIND_AMBIGUOUS")
    return matches[0]


def _read_exact_archive(
    *, snapshot_store, binding_id, root_spec, manifest, calendar_id, trading_days,
):
    try:
        binding = read_daily_held_exit_binding(
            snapshot_store,
            binding_id,
            expected_account_id=root_spec.account_id,
            expected_configuration_digest=root_spec.account_configuration_digest,
        )
    except DailyScopeExitArchiveError as exc:
        raise _refuse(exc.code) from exc
    except Exception as exc:
        raise _refuse("DAILY_SCOPE_EXIT_ARCHIVE_UNAVAILABLE") from exc
    if (
        binding.binding_id != binding_id
        or canonical(binding.policy.manifest()) != canonical(manifest)
        or binding.configuration_digest != root_spec.account_configuration_digest
        or binding.calendar_id != calendar_id
        or binding.trading_days != trading_days
    ):
        raise _refuse("DAILY_SCOPE_EXIT_ARCHIVE_BINDING_MISMATCH")
    return binding


def _origin_fills(order, *, order_id):
    """Use the validated parent order's actual Ledger fill records.

    Daily partial lots retain their ``<parent>:F<n>`` identity in the Ledger.
    This proof uses the exact archived parent order key and its replay-verified
    ``fill_progress``; it never strips or guesses a lot suffix.
    """
    if order.get("order_id") != order_id:
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_ORDER_MISMATCH", order_id)
    progress = order.get("fill_progress")
    fills = progress.get("fills") if type(progress) is dict else None
    filled_quantity = progress.get("filled_quantity") if type(progress) is dict else None
    if (
        type(fills) is not list
        or not fills
        or type(filled_quantity) is not int
        or filled_quantity <= 0
    ):
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_FILL_MISSING", order_id)
    quantities = []
    for fill in fills:
        if (
            type(fill) is not dict
            or type(fill.get("quantity")) is not int
            or fill["quantity"] <= 0
            or type(fill.get("event_identity")) is not str
            or not fill["event_identity"]
            or _HEX64.fullmatch(fill.get("raw_facts_digest", "")) is None
        ):
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_FILL_INVALID", order_id)
        quantities.append(fill["quantity"])
    if sum(quantities) != filled_quantity:
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_FILL_MISMATCH", order_id)


def _prove_origins(
    *, ledger, scheduler, snapshot_store, root_spec, state, binding,
    scope_policy, root_source_ids,
):
    if not binding.origin_order_ids:
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_MISSING")
    identities = set()
    policy_group = None
    order_contexts = []
    for origin_id in binding.origin_order_ids:
        raw_order = state.get("orders", {}).get(origin_id)
        if type(raw_order) is not dict:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_ORDER_MISSING", origin_id)
        try:
            terms = _terms_from_order(raw_order.get("terms"))
        except Exception as exc:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_TERMS_INVALID", origin_id) from exc
        if terms.side != "BUY":
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_NOT_BUY", origin_id)
        if canonical_instrument_identity(terms.instrument_id) != terms.instrument_id:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_INSTRUMENT_INVALID", origin_id)
        manifest_text = state.get("policy_bindings", {}).get(terms.policy_id)
        if type(manifest_text) is not str:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_UNBOUND", origin_id)
        try:
            origin_manifest = json.loads(manifest_text)
        except (TypeError, ValueError) as exc:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_INVALID", origin_id) from exc
        if (
            type(origin_manifest) is not dict
            or canonical(origin_manifest) != manifest_text
            or origin_manifest.get("implementation") != "paper-default-policy/10"
        ):
            # Reject /11 before invoking the public resolver, so archive
            # provenance cannot recurse through another exit selector.
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_INVALID", origin_id)

        try:
            context = resolve_daily_scope_order_context(
                ledger=ledger,
                scheduler=scheduler,
                snapshot_store=snapshot_store,
                root_spec=root_spec,
                order_id=origin_id,
            )
        except DailyScopeOrderContextError as exc:
            raise _refuse(
                "DAILY_SCOPE_EXIT_ORIGIN_UNVERIFIED",
                f"{origin_id}: {exc.code}",
            ) from exc
        if (
            context.order_id != origin_id
            or context.execution_policy.manifest().get("implementation")
                != "paper-default-policy/10"
            or context.execution_policy.policy_id != terms.policy_id
            or canonical(context.execution_policy.manifest()) != canonical(origin_manifest)
        ):
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_INVALID", origin_id)
        _origin_fills(raw_order, order_id=origin_id)
        ids = _source_ids(context.execution_policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
        if ids != root_source_ids:
            raise _refuse("DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH", origin_id)
        group = _original_policy_group(context.execution_policy)
        if policy_group is None:
            policy_group = group
        elif policy_group != group:
            raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_POLICY_GROUP_MISMATCH")
        identities.add(terms.instrument_id)
        order_contexts.append(context)

    if (
        policy_group is None
        or _original_policy_group(order_contexts[0].execution_policy) != policy_group
        or _source_ids(scope_policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
            != root_source_ids
        or identities != set(binding.policy.manifest()["daily_held_exit_only"]["held_instrument_ids"])
    ):
        raise _refuse("DAILY_SCOPE_EXIT_ORIGIN_BINDING_MISMATCH")
    return order_contexts[0].execution_policy


def _rebuild_exit_policy(
    *, ledger, state, binding, original_daily_policy, scope,
    root_spec, calendar_id, trading_days,
):
    block = daily_held_exit_capability(binding.policy.manifest())
    risk_policy = ledger.policies.get(block["risk_policy_id"])
    if (
        type(risk_policy) is not PaperDefaultPolicy
        or risk_policy.policy_id != block["risk_policy_id"]
        or risk_policy.manifest().get("implementation") != "paper-default-policy/10"
        or risk_policy.daily_held_exit_json is not None
        or state.get("policy_bindings", {}).get(risk_policy.policy_id)
            != canonical(risk_policy.manifest())
        or hashlib.sha256(canonical(risk_policy.manifest()).encode("utf-8")).hexdigest()
            != block["risk_policy_digest"]
    ):
        raise _refuse("DAILY_SCOPE_EXIT_RISK_POLICY_UNBOUND")
    if (
        _source_ids(risk_policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
            != _source_ids(root_spec.policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
        or _source_ids(scope.policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
            != _source_ids(root_spec.policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")
    ):
        raise _refuse("DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH")

    try:
        rebuilt = build_daily_held_exit_policy(
            original_daily_policy=original_daily_policy,
            current_risk_policy=risk_policy,
            held_instrument_ids=tuple(block["held_instrument_ids"]),
            policy_id=binding.policy.policy_id,
            calendar_id=calendar_id,
            calendar_digest=hashlib.sha256(
                canonical(list(trading_days)).encode("utf-8")
            ).hexdigest(),
            scope_id=scope.scope_id,
            configuration_id=root_spec.account_configuration_digest,
        )
    except (LedgerError, TypeError, ValueError, ArithmeticError) as exc:
        raise _refuse("DAILY_SCOPE_EXIT_POLICY_REBUILD_FAILED") from exc
    if canonical(rebuilt.manifest()) != canonical(binding.policy.manifest()):
        raise _refuse("DAILY_SCOPE_EXIT_POLICY_REBUILD_MISMATCH")
    return rebuilt


def resolve_daily_scope_exit_order_context(
    *, ledger, scheduler, snapshot_store, root_spec, order_id, order, terms,
    execution_policy, manifest, calendar_id, trading_days, state, lineage,
) -> DailyScopeOrderContext:
    """Prove and select the exact archived DATA scope for one /11 SELL."""
    try:
        block = daily_held_exit_capability(manifest)
    except Exception as exc:
        raise _refuse("DAILY_SCOPE_EXIT_POLICY_INVALID") from exc
    symbol_id = canonical_instrument_identity(terms.instrument_id)
    if (
        terms.side != "SELL"
        or symbol_id != terms.instrument_id
        or symbol_id not in block["held_instrument_ids"]
        or symbol_id not in block["sell_instrument_ids"]
        or block["calendar_id"] != calendar_id
        or block["configuration_id"] != root_spec.account_configuration_digest
        or block["scope_id"] == ""
        or hashlib.sha256(canonical(list(trading_days)).encode("utf-8")).hexdigest()
            != block["calendar_digest"]
        or state.get("orders", {}).get(order_id) != order
    ):
        raise _refuse("DAILY_SCOPE_EXIT_ORDER_BINDING_MISMATCH")

    binding_id = _committed_archive_id(
        ledger=ledger,
        state=state,
        policy=execution_policy,
        manifest=manifest,
        calendar_id=calendar_id,
        trading_days=trading_days,
    )
    binding = _read_exact_archive(
        snapshot_store=snapshot_store,
        binding_id=binding_id,
        root_spec=root_spec,
        manifest=manifest,
        calendar_id=calendar_id,
        trading_days=trading_days,
    )
    versions = [
        value for value in lineage.versions
        if type(value) is DailyScopeVersion and value.scope_id == binding.scope_id
    ]
    if not versions:
        raise _refuse("DAILY_SCOPE_EXIT_SCOPE_NOT_MATCHED")
    if len(versions) != 1:
        raise _refuse("DAILY_SCOPE_EXIT_SCOPE_AMBIGUOUS")
    scope = versions[0]
    scope_manifest = scope.policy.manifest()
    if (
        scope.calendar_id != binding.calendar_id
        or scope.trading_days != binding.trading_days
        or scope_manifest.get("implementation") != "paper-default-policy/10"
        or state.get("policy_bindings", {}).get(scope.policy.policy_id)
            != canonical(scope_manifest)
        or canonical(binding.policy.manifest()) != canonical(manifest)
    ):
        raise _refuse("DAILY_SCOPE_EXIT_SCOPE_BINDING_MISMATCH")

    root_source_ids = _source_ids(
        root_spec.policy, "DAILY_SCOPE_EXIT_SOURCE_CONTRACT_MISMATCH",
    )
    original_daily_policy = _prove_origins(
        ledger=ledger,
        scheduler=scheduler,
        snapshot_store=snapshot_store,
        root_spec=root_spec,
        state=state,
        binding=binding,
        scope_policy=scope.policy,
        root_source_ids=root_source_ids,
    )
    rebuilt = _rebuild_exit_policy(
        ledger=ledger,
        state=state,
        binding=binding,
        original_daily_policy=original_daily_policy,
        scope=scope,
        root_spec=root_spec,
        calendar_id=calendar_id,
        trading_days=trading_days,
    )
    if canonical(rebuilt.manifest()) != canonical(execution_policy.manifest()):
        raise _refuse("DAILY_SCOPE_EXIT_POLICY_REBUILD_MISMATCH")

    read_symbols = tuple(sorted(
        set(scope.symbols)
        | {_instrument_symbol(value) for value in block["held_instrument_ids"]}
    ))
    if terms.instrument_id not in block["held_instrument_ids"]:
        raise _refuse("DAILY_SCOPE_EXIT_ORDER_INSTRUMENT_UNPROVEN")
    return DailyScopeOrderContext(
        order_id=order_id,
        scope=scope,
        execution_policy=execution_policy,
        calendar_id=calendar_id,
        trading_days=trading_days,
        root_configuration_digest=root_spec.account_configuration_digest,
        held_exit_binding_id=binding.binding_id,
        read_symbols=read_symbols,
    )


__all__ = ["resolve_daily_scope_exit_order_context"]
