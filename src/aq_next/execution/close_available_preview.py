"""Frozen CLOSE_AVAILABLE previews backed by the original Jobs and Session.

The aggregate never saves child manual plans or grants financial admission.
After confirmation the existing close command creates each child's versioned
manual plan and records its original Ledger receipt.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path
import secrets
from typing import Mapping

from aq_next.execution.close_available import build_plan
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.persistence.ledger import (
    LedgerError, OrderTerms, anchor_state, canonical, daily_open_capability,
    execution_timing_capability, instant, money,
)


PLAN_SCHEMA = "AQN-CLOSE-AVAILABLE-PREVIEW-PLAN/1"
CONFIRM_SCHEMA = "AQN-CLOSE-AVAILABLE-CONFIRM-PLAN/1"
OPERATION = "CLOSE_AVAILABLE"


def _copy(value):
    return json.loads(canonical(value))


def _digest(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def _exit_binding_id(binding):
    if binding is None:
        return None
    from aq_next.daily_scope_exit_archive import DailyHeldExitBinding

    if (type(binding) is not DailyHeldExitBinding
            or type(binding.binding_id) is not str
            or not binding.binding_id.startswith("daily-held-exit-binding-")
            or len(binding.binding_id) != len("daily-held-exit-binding-") + 64):
        raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
    return binding.binding_id


def _coordinator(runtime):
    return getattr(runtime._coordinator, "_coordinator", runtime._coordinator)


def _request(raw, request):
    if not isinstance(request, Mapping):
        raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
    body = dict(request)
    if (set(body) != {"schema", "command_key", "operation", "account_id", "expected_ledger_version"}
            or body.get("operation") != OPERATION
            or body.get("schema") != raw._MANUAL_PREVIEW_REQUEST_SCHEMA
            or type(body.get("command_key")) is not str or not 1 <= len(body["command_key"]) <= 256
            or any(ord(c) < 0x20 for c in body["command_key"])
            or type(body.get("account_id")) is not str or not 1 <= len(body["account_id"]) <= 128
            or any(ord(c) < 0x20 for c in body["account_id"])
            or type(body.get("expected_ledger_version")) is not int or body["expected_ledger_version"] < 0):
        raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
    return body


def _read_job(raw, key):
    with raw._read_db() as db:
        db.execute("BEGIN")
        try:
            raw._verify(db)
            row = db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone()
            db.commit()
        except BaseException:
            db.rollback()
            raise
    return None if row is None else (json.loads(row[0]), json.loads(row[1]))


def _record_digest(record):
    material = _copy(record)
    material["response"]["preview_digest"] = None
    return _digest(material)


def _validate_record(record):
    if (type(record) is not dict or record.get("schema") != PLAN_SCHEMA
            or type(record.get("response")) is not dict
            or record["response"].get("operation") != OPERATION):
        raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
    if record["response"].get("preview_digest") is not None:
        if (record["response"].get("preview_digest") != _record_digest(record)
                or type(record.get("initial_snapshot")) is not dict
                or type(record.get("plan")) is not dict):
            raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
    bindings = record.get("bindings")
    if type(bindings) is dict and "daily_exit_binding_id" in bindings:
        value = bindings["daily_exit_binding_id"]
        if (type(value) is not str
                or not value.startswith("daily-held-exit-binding-")
                or len(value) != len("daily-held-exit-binding-") + 64
                or any(character not in "0123456789abcdef" for character in value[-64:])):
            raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")


def read_record(runtime, command_key):
    """Read the integrity-checked aggregate without refreshing it or trading."""
    if type(command_key) is not str or not command_key:
        raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
    saved = _read_job(_coordinator(runtime), "close-available-preview:" + command_key)
    if saved is None:
        return None
    request, record = saved
    _validate_record(record)
    if (record.get("command_key") != command_key
            or record.get("request_digest") != _digest(request)):
        raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
    return record


def _execution_binding(raw):
    return {
        "price_resolver_digest": raw._manual_preview_callback_digest(raw._price_resolver),
        "phase_resolver_digest": raw._manual_preview_callback_digest(raw._phase_selection_resolver),
        "risk_gate_binding_digest": _risk_binding_digest(raw),
    }


def _risk_binding_digest(raw):
    """Bind original persisted Risk state across a same-profile cold restart.

    Only the concrete policy-bound owner qualifies for a durable binding.
    Other owners keep the single-order preview's process-local identity.
    This projection does not grant an admission or replace final Risk checks.
    """
    from aq_next.paper_application import _PolicyBoundGate
    from aq_next.execution.paper_risk_gate import PaperRiskGate
    from aq_next.execution.risk_policy_store import RiskPolicyStore
    from aq_next.execution.risk_lock_store import RiskLockStore

    owner = raw.risk_gate
    if type(owner) is not _PolicyBoundGate:
        return raw._manual_preview_risk_binding_digest()
    store = owner._store
    account_id = raw.ledger.snapshot()["account_id"]
    if (type(owner._gate) is not PaperRiskGate or type(store) is not RiskPolicyStore
            or store._profile_lease is not raw.profile_lease
            or owner._ledger is not raw.ledger or owner._account_id != account_id):
        raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
    raw.profile_lease.assert_store_path(store.path)
    locks = owner._locks
    lock_binding = None
    if locks is not None:
        if type(locks) is not RiskLockStore or locks._profile_lease is not raw.profile_lease:
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        raw.profile_lease.assert_store_path(locks.path)
        lock_binding = {"path": str(Path(locks.path).resolve()), "active": locks.active()}
    return _digest({
        "schema": "AQN-CLOSE-AVAILABLE-RISK-BINDING/1",
        "account_id": account_id, "profile_scope_digest": raw._manual_preview_profile_digest(),
        "owner_type": f"{type(owner).__module__}.{type(owner).__qualname__}",
        "gate_type": f"{type(owner._gate).__module__}.{type(owner._gate).__qualname__}",
        "policy_store_path": str(Path(store.path).resolve()),
        "policy_state": store.read(account_id), "locks": lock_binding,
    })


def _quote_owner(raw):
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    owner = getattr(raw._price_resolver, "__self__", None)
    return owner if (type(owner) is ObservedPaperMarketData
                     and getattr(raw._price_resolver, "__func__", None)
                     is ObservedPaperMarketData.price_for) else None


def _quote(raw, instrument_id, target_date):
    if not callable(raw._price_resolver):
        raise LedgerError("PAPER_QUOTE_NOT_READY")
    with localcontext() as context:
        context.prec = 50
        owner = _quote_owner(raw)
        reference = owner.price_reference_for(instrument_id, target_date) if owner else None
        value = reference["price"] if reference is not None else raw._price_resolver(instrument_id, target_date, "SELL")
        context.prec = 50
        price = money(value)
        if price <= 0:
            raise LedgerError("PAPER_QUOTE_INVALID")
        return format(price, "f"), _copy(reference)


@contextmanager
def quote_commit_scope(runtime, record):
    """Keep original source-revocation fences through one child Ledger call.

    The Runtime enters this local-only scope after its original Session
    admission guard. It never covers provider reads or the whole batch.
    """
    _validate_record(record)
    raw = _coordinator(runtime)
    owner = _quote_owner(raw)
    with ExitStack() as scopes:
        for quote in record["bindings"]["quotes"].values():
            reference = quote["source_reference"]
            if reference is None:
                continue
            if owner is None:
                raise LedgerError("PAPER_QUOTE_SOURCE_INVALIDATED")
            try:
                scopes.enter_context(owner.quote_reference_commit_scope(
                    reference, expires_at=record["response"]["expires_at"],
                ))
            except LedgerError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise LedgerError(code if type(code) is str else "PAPER_QUOTE_SOURCE_INVALIDATED") from exc
        yield


def _build(
    runtime, raw, body, policy_id, calendar_id, preset_binding, bind_preset,
    daily_scope_context=None, daily_exit_binding=None,
):
    snapshot = runtime._ledger.snapshot()
    if (body["account_id"] != snapshot.get("account_id")
            or body["expected_ledger_version"] != snapshot.get("version")):
        raise LedgerError("PAPER_ORDER_PREVIEW_LEDGER_CHANGED")
    policy = runtime._ledger.policies.get(policy_id)
    if not isinstance(policy, PaperDefaultPolicy):
        raise LedgerError("POLICY_UNAVAILABLE")
    reading, clock_binding = raw._manual_preview_clock()
    target_date = runtime._manual_order_target_date(policy_id, calendar_id, reading=reading)
    scope = raw._manual_preview_profile_digest()
    preset = raw._manual_preview_preset_binding(preset_binding, bind_preset=bind_preset)
    daily_scope_binding = None
    if daily_scope_context is not None:
        from aq_next.execution.coordinator import (
            manual_daily_scope_binding, manual_daily_scope_execution_policy,
        )

        daily_scope_binding = manual_daily_scope_binding(
            daily_scope_context, account_id=snapshot["account_id"],
        )
        ordinary_policy = (
            runtime._ledger.policies.get(preset.get("policy_id"))
            if isinstance(preset, Mapping) else None
        )
        scoped_execution_policy = manual_daily_scope_execution_policy(
            runtime._ledger, daily_scope_context,
            policy_id=policy_id, calendar_id=calendar_id,
            **({"held_exit_binding": daily_exit_binding,
                "current_risk_policy": ordinary_policy}
               if daily_exit_binding is not None else {}),
        )
        if (not bind_preset or preset is None
                or scoped_execution_policy is not policy
                or daily_scope_binding["calendar_id"] != calendar_id):
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        if daily_exit_binding is None:
            if (preset.get("policy_id") != policy_id
                    or preset.get("policy_manifest_digest") != _digest(policy.manifest())
                    or preset.get("calendar_id") != calendar_id
                    or preset.get("calendar_digest") != _digest(
                        list(runtime._ledger.calendars.get(calendar_id, ()))
                    )):
                raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
        elif (type(ordinary_policy) is not PaperDefaultPolicy
                or preset.get("policy_id") != ordinary_policy.policy_id
                or preset.get("policy_manifest_digest") != _digest(ordinary_policy.manifest())
                or preset.get("calendar_id") != calendar_id
                or preset.get("calendar_digest") != _digest(
                    list(runtime._ledger.calendars.get(calendar_id, ()))
                )
                or _exit_binding_id(daily_exit_binding) is None
                or canonical(daily_exit_binding.policy.manifest()) != canonical(policy.manifest())
                or daily_exit_binding.risk_policy_id != ordinary_policy.policy_id):
            raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
    elif daily_exit_binding is not None:
        raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
    quotes = {}

    def resolve(instrument, date, _side):
        price, reference = _quote(raw, instrument, date)
        quotes[instrument] = {"price": price, "source_reference": reference}
        return price

    plan = build_plan(command_key=body["command_key"], state=snapshot, target_date=target_date,
                      policy=policy, policy_id=policy_id, calendar_id=calendar_id,
                      price_resolver=resolve)
    expires = [reading.upper + raw._MANUAL_PREVIEW_TTL]
    impacts = []
    for item in plan["items"]:
        child_impacts = []
        fee_total = Decimal(0)
        fee_lines = {}
        fee_known = True
        try:
            for child in item["children"]:
                owner_plan = raw._manual_plan(
                    instrument_id=item["instrument_id"], side="SELL", quantity=child["quantity"],
                    limit_price=child["limit_price"], policy_id=policy_id,
                    calendar_id=calendar_id, target_date=target_date,
                )
                if owner_plan.get("expected_version") != snapshot["version"]:
                    raise LedgerError("PAPER_ORDER_PREVIEW_LEDGER_CHANGED")
                terms = OrderTerms(**owner_plan["terms"])
                expires.append(instant(terms.expires_at))
                impact = raw._manual_preview_impact(
                    operation="SUBMIT", terms=terms, policy=policy, snapshot=snapshot, reading=reading,
                )
                fee_total += money(impact["estimated_fee_total"])
                for line in impact["estimated_fee_lines"]:
                    fee_lines[line["name"]] = fee_lines.get(line["name"], Decimal(0)) + money(line["amount"])
                child_impacts.append({
                    **_copy(child), "impact": impact,
                    "estimated_fee_total": impact["estimated_fee_total"],
                    "estimated_fee_lines": _copy(impact["estimated_fee_lines"]),
                })
        except Exception as exc:
            if getattr(exc, "code", None) == "PAPER_ORDER_PREVIEW_LEDGER_CHANGED":
                raise
            code = getattr(exc, "code", None)
            item["initial_residual_reasons"].append(code if type(code) is str else "MANUAL_ORDER_PREVIEW_NOT_READY")
            item["children"] = []
            item["planned_quantity"] = 0
            child_impacts, fee_lines, fee_known = [], {}, False
        if (not item["children"]
                and item["initial_sellable_quantity"] > item["reserved_quantity"]):
            fee_known = False
        impacts.append({
            "instrument_id": item["instrument_id"], "held_quantity": item["held_quantity"],
            "sellable_quantity": item["initial_sellable_quantity"],
            "reserved_quantity": item["reserved_quantity"], "planned_quantity": item["planned_quantity"],
            "unavailable_quantity": item["held_quantity"] - item["planned_quantity"],
            "estimated_fee_total": format(fee_total, "f") if fee_known else None,
            "estimated_fee_lines": [{"name": name, "amount": format(amount, "f")}
                                    for name, amount in sorted(fee_lines.items())],
            "reasons": list(item["initial_residual_reasons"]), "children": child_impacts,
        })
    risk_version = getattr(raw.risk_gate, "policy_version", None)
    expires_at = min(expires).isoformat()
    bindings = {
        "account_id": snapshot["account_id"], "profile_scope_digest": scope,
        "strategy_version": runtime._strategy_version,
        "policy_id": policy_id, "policy_manifest_digest": _digest(policy.manifest()),
        "calendar_id": calendar_id, "calendar_digest": _digest(list(runtime._ledger.calendars.get(calendar_id, ()))),
        "clock_binding_digest": clock_binding, "clock_origin": reading.origin,
        "clock_lower": reading.lower.isoformat(), "clock_upper": reading.upper.isoformat(),
        "execution_binding": _execution_binding(raw),
        "risk_policy_version": risk_version() if callable(risk_version) else None,
        "preset_binding_tracked": bind_preset, "preset_binding": preset,
        "quotes": quotes,
    }
    if daily_scope_binding is not None:
        bindings["daily_scope_binding"] = daily_scope_binding
    exit_binding_id = _exit_binding_id(daily_exit_binding)
    if exit_binding_id is not None:
        bindings["daily_exit_binding_id"] = exit_binding_id
    evidence = {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1",
        "account_binding": {"account_id": snapshot["account_id"], "origin": snapshot["origin"], "profile_scope_digest": scope},
        "ledger": {"version": snapshot["version"], "snapshot_sha256": _digest(anchor_state(snapshot))},
        "trusted_clock": {"origin": reading.origin, "lower": reading.lower.isoformat(),
                          "upper": reading.upper.isoformat(), "owner_binding_digest": clock_binding},
        "policy": {"policy_id": policy_id, "manifest_digest": bindings["policy_manifest_digest"],
                   "calendar_id": calendar_id, "calendar_digest": bindings["calendar_digest"]},
        "strategy_version": runtime._strategy_version, "risk_policy_version": bindings["risk_policy_version"],
        "execution_binding": bindings["execution_binding"], "quote_sources": quotes,
        "preset_activation": preset,
    }
    if daily_scope_binding is not None:
        evidence["daily_scope"] = daily_scope_binding
    if exit_binding_id is not None:
        evidence["daily_exit_binding_id"] = exit_binding_id
    planned_impacts = [item for item in impacts if item["planned_quantity"] > 0]
    total_fee_known = all(item["estimated_fee_total"] is not None for item in planned_impacts)
    total_fee = sum((money(item["estimated_fee_total"]) for item in planned_impacts), Decimal(0)) if total_fee_known else None
    total_fee_lines = {}
    if total_fee_known:
        for item in planned_impacts:
            for line in item["estimated_fee_lines"]:
                total_fee_lines[line["name"]] = total_fee_lines.get(line["name"], Decimal(0)) + money(line["amount"])
    response = {
        "schema": raw._MANUAL_PREVIEW_SCHEMA, "status": "PREVIEW_READY",
        "preview_id": "P-" + secrets.token_urlsafe(24), "preview_digest": None,
        "account_id": snapshot["account_id"], "ledger_version": snapshot["version"],
        "operation": OPERATION, "original_terms": None,
        "proposed_terms": {
            "action": OPERATION,
            "target_date": plan["target_date"],
            "timing_policy_id": execution_timing_capability(policy.manifest())["policy_id"],
            "items": [
            {"instrument_id": item["instrument_id"], "quantity": item["planned_quantity"],
             "limit_price": item["limit_price"]} for item in plan["items"]]},
        "impact": {
            "impact_contract_id": "AQN-PAPER-MANUAL-ORDER-IMPACT/1", "items": impacts,
            "estimated_fee_total": format(total_fee, "f") if total_fee_known else None,
            "estimated_fee_lines": [{"name": name, "amount": format(amount, "f")}
                                    for name, amount in sorted(total_fee_lines.items())],
            "fee_estimate_scope": "PLANNED_CHILDREN_ONLY",
            "planned_quantity": sum(item["planned_quantity"] for item in impacts),
        },
        "evidence": evidence, "expires_at": expires_at, "confirmable": True,
    }
    if not any(item["children"] for item in plan["items"]):
        response.update(status="NOT_READY", error_code="MANUAL_ORDER_PREVIEW_NOT_READY",
                        reason="CLOSE_AVAILABLE_NO_SELLABLE_CHILDREN", confirmable=False)
    record = {
        "schema": PLAN_SCHEMA, "command_key": body["command_key"], "request_digest": _digest(body),
        "initial_snapshot": snapshot, "plan": plan, "bindings": bindings, "response": response,
    }
    response["preview_digest"] = _record_digest(record)
    return record


def _check_current(
    runtime, record, *, preset_binding, bind_preset, expected_ledger_state,
    quotes, daily_scope_context=None, daily_scope_position_change_ids=(),
    daily_exit_binding=None,
):
    raw = _coordinator(runtime)
    try:
        _validate_record(record)
        raw._assert_emergency_stop_clear()
        binding, response = record["bindings"], record["response"]
        if binding.get("daily_exit_binding_id") != _exit_binding_id(daily_exit_binding):
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        reading, clock_binding = raw._manual_preview_clock()
        if (clock_binding != binding["clock_binding_digest"] or reading.origin != binding["clock_origin"]
                or reading.lower < instant(binding["clock_lower"]) or reading.upper < instant(binding["clock_upper"])
                or reading.upper >= instant(response["expires_at"])):
            return "EXPIRED", "MANUAL_ORDER_PREVIEW_EXPIRED"
        if (reading.upper - reading.lower != instant(binding["clock_upper"]) - instant(binding["clock_lower"])
                or raw._manual_preview_profile_digest() != binding["profile_scope_digest"]
                or runtime._strategy_version != binding["strategy_version"]):
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        snapshot = runtime._ledger.snapshot()
        expected = record["initial_snapshot"] if expected_ledger_state is None else expected_ledger_state
        if (snapshot.get("account_id") != binding["account_id"] or snapshot.get("origin") != "PAPER_DEFAULT"
                or canonical(anchor_state(snapshot)) != canonical(anchor_state(expected))):
            return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
        if not snapshot.get("new_enabled") or snapshot.get("hard_lock") or snapshot.get("timing_pending"):
            return "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY"
        policy = runtime._ledger.policies.get(binding["policy_id"])
        if not isinstance(policy, PaperDefaultPolicy):
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        target_date = record["plan"].get("target_date")
        current_target = runtime._manual_order_target_date(
            binding["policy_id"], binding["calendar_id"], reading=reading,
        )
        if current_target != target_date:
            return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
        if daily_open_capability(policy.manifest()) is not None:
            from aq_next.execution.daily_open_policy import daily_order_window

            _window_start, target_open = daily_order_window(
                trading_days=runtime._ledger.calendars.get(binding["calendar_id"], ()),
                knowledge_cutoff=binding["clock_lower"],
                decision_at=binding["clock_upper"], target_date=target_date,
            )
            if reading.upper >= target_open:
                return "EXPIRED", "MANUAL_ORDER_PREVIEW_EXPIRED"
        preset = raw._manual_preview_preset_binding(preset_binding, bind_preset=bind_preset)
        if (bind_preset != binding["preset_binding_tracked"]
                or canonical(preset) != canonical(binding["preset_binding"])):
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        daily_scope_binding = binding.get("daily_scope_binding")
        if daily_scope_binding is not None:
            if daily_scope_context is None:
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            from aq_next.execution.coordinator import (
                manual_daily_scope_binding,
                manual_daily_scope_binding_status,
            )

            current_scope = manual_daily_scope_binding(
                daily_scope_context, account_id=snapshot.get("account_id"),
            )
            expected_scope_state = record["initial_snapshot"] if expected_ledger_state is None else expected
            if (current_scope.get("ledger_version") != expected_scope_state.get("version")
                    or current_scope.get("ledger_state_digest")
                        != _digest(expected_scope_state)):
                return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            scope_stale = manual_daily_scope_binding_status(
                daily_scope_binding, current_scope,
                allow_book_change=expected_ledger_state is not None,
                allow_position_change_ids=daily_scope_position_change_ids,
            )
            if scope_stale is not None:
                return scope_stale
        elif daily_scope_context is not None:
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        risk_version = getattr(raw.risk_gate, "policy_version", None)
        if (not isinstance(policy, PaperDefaultPolicy) or _digest(policy.manifest()) != binding["policy_manifest_digest"]
                or _digest(list(runtime._ledger.calendars.get(binding["calendar_id"], ()))) != binding["calendar_digest"]
                or _execution_binding(raw) != binding["execution_binding"]
                or (risk_version() if callable(risk_version) else None) != binding["risk_policy_version"]):
            return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        for instrument, quote in binding["quotes"].items():
            reference = quote["source_reference"]
            if reference is not None:
                owner = _quote_owner(raw)
                if owner is None:
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
                if quotes and owner.validate_price_reference(reference) is not True:
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
                owner.assert_quote_reference_commit_current(reference, expires_at=response["expires_at"])
            if quotes:
                price, _new_reference = _quote(raw, instrument, record["plan"]["target_date"])
                if price != quote["price"]:
                    return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
        # A resolver is an external callback. Prove it did not change the
        # account, clock, strategy or risk binding after their earlier read.
        if quotes:
            return _check_current(runtime, record, preset_binding=preset_binding, bind_preset=bind_preset,
                                  expected_ledger_state=expected_ledger_state, quotes=False,
                                  daily_scope_context=daily_scope_context,
                                  daily_scope_position_change_ids=daily_scope_position_change_ids,
                                  daily_exit_binding=daily_exit_binding)
        return None
    except Exception as exc:
        code = getattr(exc, "code", None)
        refusal = raw._manual_preview_error(OPERATION, code or "MANUAL_ORDER_PREVIEW_INVALIDATED")
        return refusal["status"], refusal["error_code"]


def check_current(runtime, record, *, preset_binding=None, bind_preset=False,
                  expected_ledger_state=None, check_quotes=True,
                  daily_scope_context=None, daily_scope_position_change_ids=(),
                  daily_exit_binding=None):
    """Check frozen bindings; caller must prove any supplied continuation state."""
    return _check_current(runtime, record, preset_binding=preset_binding, bind_preset=bind_preset,
                          expected_ledger_state=expected_ledger_state, quotes=check_quotes,
                          daily_scope_context=daily_scope_context,
                          daily_scope_position_change_ids=daily_scope_position_change_ids,
                          daily_exit_binding=daily_exit_binding)


def preview(
    runtime, *, request, policy_id, calendar_id, preset_binding=None,
    bind_preset=False, daily_scope_context=None, daily_exit_binding=None,
):
    raw = _coordinator(runtime)
    body = _request(raw, request)
    key = "close-available-preview:" + body["command_key"]
    try:
        existing = raw._existing_plan(key, body)
        if existing is not None:
            _validate_record(existing)
            if (existing.get("bindings", {}).get("daily_exit_binding_id")
                    != _exit_binding_id(daily_exit_binding)):
                return raw._manual_preview_error(
                    OPERATION, "MANUAL_ORDER_PREVIEW_INVALIDATED",
                    account_id=body["account_id"],
                    ledger_version=body["expected_ledger_version"],
                )
            saved_scope = existing.get("bindings", {}).get("daily_scope_binding")
            if daily_scope_context is not None:
                if saved_scope is None:
                    return raw._manual_preview_error(
                        OPERATION, "MANUAL_ORDER_PREVIEW_INVALIDATED",
                        account_id=body["account_id"],
                        ledger_version=body["expected_ledger_version"],
                    )
                from aq_next.execution.coordinator import (
                    manual_daily_scope_binding,
                    manual_daily_scope_binding_status,
                )

                try:
                    current_scope = manual_daily_scope_binding(
                        daily_scope_context, account_id=body["account_id"],
                    )
                    stale_scope = manual_daily_scope_binding_status(saved_scope, current_scope)
                except LedgerError as exc:
                    stale_scope = (
                        "INVALIDATED", getattr(exc, "code", "MANUAL_ORDER_PREVIEW_INVALIDATED"),
                    )
                if stale_scope is not None:
                    return raw._manual_preview_error(
                        OPERATION, stale_scope[1],
                        account_id=body["account_id"],
                        ledger_version=body["expected_ledger_version"],
                    )
            elif saved_scope is not None:
                return raw._manual_preview_error(
                    OPERATION, "MANUAL_ORDER_PREVIEW_INVALIDATED",
                    account_id=body["account_id"],
                    ledger_version=body["expected_ledger_version"],
                )
            return _copy(existing["response"])
        with localcontext() as context:
            context.prec = 50
            record = _build(
                runtime, raw, body, policy_id, calendar_id, preset_binding,
                bind_preset, daily_scope_context=daily_scope_context,
                daily_exit_binding=daily_exit_binding,
            )
        stale = check_current(
            runtime, record, preset_binding=preset_binding,
            bind_preset=bind_preset, daily_scope_context=daily_scope_context,
            daily_exit_binding=daily_exit_binding,
        )
        if stale is not None:
            status, code = stale
            # Preserve the reviewed positions and unavailable reasons even if
            # a final current-state check makes this preview non-confirmable.
            record["response"].update(status=status, error_code=code, reason=code, confirmable=False)
            record["response"]["preview_digest"] = _record_digest(record)
    except LedgerError as exc:
        if exc.code == "INTENT_IDEMPOTENCY_CONFLICT":
            raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
        # A refusal describes this attempt only. Freezing it as a saved plan
        # would make the same command key permanently unusable, because a
        # stored plan is replayed verbatim instead of being rebuilt.
        return raw._manual_preview_error(
            OPERATION, exc.code, account_id=body["account_id"],
            ledger_version=runtime._ledger.snapshot()["version"],
        )
    except Exception as exc:
        return raw._manual_preview_error(
            OPERATION, getattr(exc, "code", None), account_id=body["account_id"],
            ledger_version=body["expected_ledger_version"],
        )
    try:
        return _copy(raw._saved_plan(key, body, lambda: record)["response"])
    except LedgerError as exc:
        if exc.code == "INTENT_IDEMPOTENCY_CONFLICT":
            raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
        raise


def prepare_confirmation(
    runtime, *, request, preset_binding=None, bind_preset=False,
    daily_scope_context=None, daily_exit_binding=None,
):
    raw = _coordinator(runtime)
    body = raw._manual_confirm_request_body(request)
    record = read_record(runtime, body["command_key"])
    response = record["response"] if record is not None else {"operation": OPERATION, "preview_id": body["preview_id"]}

    def refuse(status, code):
        current = runtime._ledger.snapshot()
        return raw._manual_confirm_refusal(response, status, code, account_id=current.get("account_id"),
                                           ledger_version=current.get("version"))

    if record is None or response.get("status") != "PREVIEW_READY":
        return refuse("NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY")
    if (body["preview_id"] != response["preview_id"] or body["preview_digest"] != response["preview_digest"]
            or body["expected_account_id"] != response["account_id"]
            or body["expected_ledger_version"] != response["ledger_version"]):
        return refuse("STALE", "MANUAL_ORDER_PREVIEW_STALE")
    key = "close-available-confirm:" + body["command_key"]
    confirmation = {"schema": CONFIRM_SCHEMA, "command_key": body["command_key"],
                    "preview_plan_digest": _digest(record), "preview_id": response["preview_id"],
                    "preview_digest": response["preview_digest"]}
    try:
        existing = raw._existing_plan(key, body)
    except LedgerError as exc:
        if exc.code == "INTENT_IDEMPOTENCY_CONFLICT":
            raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
        raise
    if existing is not None and canonical(existing) != canonical(confirmation):
        raise LedgerError("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
    store = runtime._session_store
    if store is None:
        return refuse("NOT_READY", "CLOSE_AVAILABLE_SESSION_REQUIRED")
    saved_plan = store.load_close_available_plan(body["command_key"])
    if saved_plan is not None:
        if existing is None or canonical(saved_plan) != canonical(record["plan"]):
            raise LedgerError("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
        return record
    stale = check_current(
        runtime, record, preset_binding=preset_binding,
        bind_preset=bind_preset, daily_scope_context=daily_scope_context,
        daily_exit_binding=daily_exit_binding,
    )
    if stale is not None:
        return refuse(*stale)
    with store.coordinator_commit_guard(), quote_commit_scope(runtime, record):
        stale = _check_current(runtime, record, preset_binding=preset_binding, bind_preset=bind_preset,
                               expected_ledger_state=None, quotes=False,
                               daily_scope_context=daily_scope_context,
                               daily_exit_binding=daily_exit_binding)
        if stale is not None:
            return refuse(*stale)
        raw._saved_plan(key, body, lambda: confirmation)
        store.record_close_available_plan(command_key=body["command_key"], plan=record["plan"],
                                           ledger_state=record["initial_snapshot"])
    return record


__all__ = ["PLAN_SCHEMA", "check_current", "prepare_confirmation", "preview", "quote_commit_scope", "read_record"]
