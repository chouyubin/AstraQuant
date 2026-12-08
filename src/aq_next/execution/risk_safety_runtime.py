"""Pure helpers for the PaperApplication SAFE15 consumer.

The Application supplies every trusted value (Ledger observation, current
policy, scheduler status, profile/configuration identity and guard epoch).
This module only shapes the already qualified inputs for the frozen risk
stores; it has no clock, storage, network, or account authority.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import closing
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from aq_next.execution.risk_safety_contract import (
    CONTRACT_ID,
    MAX_GAP_SECONDS,
    RECOVERY_CONTRACT_KEY,
    SAFE_LOCK_PREFIX,
    TARGET_SAMPLE_SECONDS,
    SafetyContractError,
    quote_age_limit,
    recovery_enabled,
    sha256_json,
    threshold_specs,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.execution.daily_risk_reference import daily_reference_from_facts


def recovery_is_enabled(policy: object) -> bool:
    return isinstance(policy, Mapping) and recovery_enabled(policy)


def sampling_due(lower: datetime, previous_lower: datetime | None) -> bool:
    """Apply the fixed 60 second sample target using trusted lower bounds."""
    if lower.tzinfo is None or lower.utcoffset() is None:
        return False
    if previous_lower is None:
        return True
    if previous_lower.tzinfo is None or previous_lower.utcoffset() is None:
        return True
    delta = (lower - previous_lower).total_seconds()
    return delta >= TARGET_SAMPLE_SECONDS


def transition_reset_reason(
    previous: Mapping[str, Any] | None,
    *,
    lower: datetime,
    upper: datetime,
    origin: str,
    boot_epoch: str,
    configuration_digest: str,
    risk_policy_version: int,
    risk_policy_digest: str,
    ledger_version: int,
    high_water_mark: str,
    daily_reference_digest: str | None = None,
) -> str | None:
    """Return a stable reset cause when a verified prior SAFE row changed."""
    if previous is None:
        return None
    observation = previous.get("observation")
    if not isinstance(observation, Mapping):
        return "OBSERVATION_UNAVAILABLE"
    if previous.get("kind") == "RESET" or observation.get("kind") == "RESET":
        return None
    prior_clock = observation.get("clock")
    if not isinstance(prior_clock, Mapping):
        return "OBSERVATION_UNAVAILABLE"
    if observation.get("boot_epoch") != boot_epoch:
        return "BOOT_CHANGED"
    if prior_clock.get("origin") != origin:
        return "CLOCK_REGRESSION"
    try:
        prior_lower = datetime.fromisoformat(str(prior_clock["lower"]).replace("Z", "+00:00"))
        prior_upper = datetime.fromisoformat(str(prior_clock["upper"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError):
        return "OBSERVATION_UNAVAILABLE"
    if lower < prior_lower or upper < prior_upper:
        return "CLOCK_REGRESSION"
    if (upper - prior_lower).total_seconds() > MAX_GAP_SECONDS:
        return "OBSERVATION_GAP"
    if observation.get("configuration_digest") != configuration_digest:
        return "CONFIG_CHANGED"
    if (observation.get("risk_policy_version") != risk_policy_version
            or observation.get("risk_policy_digest") != risk_policy_digest):
        return "POLICY_CHANGED"
    if observation.get("ledger_version") != ledger_version:
        return "LEDGER_CHANGED"
    try:
        previous_hwm = Decimal(str(observation["high_water_mark"]))
        current_hwm = Decimal(high_water_mark)
    except (KeyError, InvalidOperation, TypeError, ValueError):
        return "OBSERVATION_UNAVAILABLE"
    if not previous_hwm.is_finite() or not current_hwm.is_finite():
        return "OBSERVATION_UNAVAILABLE"
    if current_hwm != previous_hwm:
        return "HIGH_WATER_MARK_CHANGED"
    prior_reference = observation.get("daily_reference")
    prior_digest = prior_reference.get("reference_digest") if isinstance(prior_reference, Mapping) else None
    if prior_digest != daily_reference_digest:
        return "DAILY_REFERENCE_CHANGED"
    return None


def reset_observation(
    contract: Mapping[str, Any], lock_id: str, reason_code: str
) -> dict[str, Any]:
    if not isinstance(contract, Mapping):
        raise SafetyContractError("SAFETY_CONTRACT_INVALID")
    if not isinstance(lock_id, str) or not lock_id.startswith(SAFE_LOCK_PREFIX):
        raise SafetyContractError("SAFETY_LOCK_REQUIRED")
    allowed = {
        "OBSERVATION_UNAVAILABLE", "CLOCK_UNTRUSTED", "CLOCK_REGRESSION",
        "OBSERVATION_GAP", "BOOT_CHANGED", "POLICY_CHANGED", "CONFIG_CHANGED",
        "LEDGER_CHANGED", "HIGH_WATER_MARK_CHANGED", "PAUSED", "STOPPED",
        "HARD_LOCK", "TIMING_PENDING", "QUOTE_MISSING", "QUOTE_STALE",
        "GUARD_FAILED", "CONTRACT_DISABLED",
        "DAILY_REFERENCE_CHANGED",
    }
    if reason_code not in allowed:
        raise SafetyContractError("SAFETY_RESET_INVALID")
    return {
        "kind": "RESET",
        "contract_id": CONTRACT_ID,
        "lock_id": lock_id,
        "account_id": contract["account_id"],
        "profile_id": contract["profile_id"],
        "configuration_digest": contract["configuration_digest"],
        "reason_code": reason_code,
    }


def safety_contract(
    *,
    account_id: str,
    profile_id: str,
    configuration_digest: str,
    risk_policy_version: int,
    policy_snapshot: Mapping[str, Any],
    trigger_input_digest: str,
    high_water_mark_baseline: str,
) -> dict[str, Any]:
    """Bind a trigger to verified identity, policy and original HWM facts."""
    snapshot = dict(policy_snapshot)
    if not recovery_enabled(snapshot):
        raise SafetyContractError("SAFETY_CONTRACT_INVALID")
    if not threshold_specs(snapshot):
        raise SafetyContractError("SAFETY_CONTRACT_INVALID")
    return {
        "contract_id": CONTRACT_ID,
        "account_id": account_id,
        "profile_id": profile_id,
        "configuration_digest": configuration_digest,
        "risk_policy_version": risk_policy_version,
        "risk_policy_digest": sha256_json(snapshot),
        "policy_snapshot": snapshot,
        "trigger_input_digest": trigger_input_digest,
        "high_water_mark_baseline": high_water_mark_baseline,
    }


def _checks_by_rule(checks: Sequence[tuple[str, Decimal, Decimal, bool]]) -> dict[str, tuple[Decimal, Decimal, bool]]:
    result: dict[str, tuple[Decimal, Decimal, bool]] = {}
    for rule_id, threshold, metric, triggered in checks:
        if rule_id in result or not isinstance(threshold, Decimal) or not isinstance(metric, Decimal):
            raise SafetyContractError("SAFETY_RULE_INVALID")
        if not threshold.is_finite() or not metric.is_finite() or type(triggered) is not bool:
            raise SafetyContractError("SAFETY_RULE_INVALID")
        result[rule_id] = (threshold, metric, triggered)
    return result


def build_safe_observation(
    *,
    contract: Mapping[str, Any],
    current_policy: Mapping[str, Any],
    risk_policy_version: int,
    inputs: Any,
    original_checks: Sequence[tuple[str, Decimal, Decimal, bool]],
    current_checks: Sequence[tuple[str, Decimal, Decimal, bool]],
    high_water_mark: str,
    required_valuation_instrument_ids: Sequence[str],
    scheduler: Mapping[str, Any],
    guard_epoch: int,
    boot_epoch: str,
) -> dict[str, Any]:
    """Project a full qualified account/rule observation into SAFE15 schema."""
    if not isinstance(contract, Mapping) or not isinstance(current_policy, Mapping):
        raise SafetyContractError("SAFETY_OBSERVATION_INVALID")
    if type(risk_policy_version) is not int or type(guard_epoch) is not int:
        raise SafetyContractError("SAFETY_OBSERVATION_INVALID")
    if not isinstance(boot_epoch, str) or not boot_epoch:
        raise SafetyContractError("SAFETY_CLOCK_INVALID")
    facts = inputs.facts()
    snapshot = facts.get("snapshot")
    if not isinstance(snapshot, Mapping):
        raise SafetyContractError("SAFETY_OBSERVATION_INVALID")
    original = contract.get("policy_snapshot")
    if not isinstance(original, Mapping):
        raise SafetyContractError("SAFETY_CONTRACT_INVALID")
    expected = {}
    expected.update({("ORIGINAL", key): value for key, value in threshold_specs(original).items()})
    expected.update({("CURRENT", key): value for key, value in threshold_specs(current_policy).items()})
    check_rows = (
        {("ORIGINAL", key): value for key, value in _checks_by_rule(original_checks).items()}
        | {("CURRENT", key): value for key, value in _checks_by_rule(current_checks).items()}
    )
    if set(check_rows) != set(expected):
        raise SafetyContractError("SAFETY_RULE_COVERAGE_INVALID")
    rule_results = []
    for policy_name, rule_id in sorted(expected, key=lambda item: (item[0], ("R1", "R2", "R11", "R12").index(item[1]))):
        spec = expected[(policy_name, rule_id)]
        threshold, metric, triggered = check_rows[(policy_name, rule_id)]
        if str(threshold) != spec["threshold"] and Decimal(spec["threshold"]) != threshold:
            raise SafetyContractError("SAFETY_RULE_THRESHOLD_INVALID")
        rule_results.append({
            "policy": policy_name,
            "rule_id": rule_id,
            "rule_key": spec["rule_key"],
            "metric_value": str(metric),
            "threshold": spec["threshold"],
            "triggered": triggered,
            "basis": spec["basis"],
        })
    if any(row["triggered"] for row in rule_results):
        raise SafetyContractError("SAFETY_THRESHOLD_ACTIVE")

    required = sorted(set(required_valuation_instrument_ids))
    if len(required) != len(required_valuation_instrument_ids):
        raise SafetyContractError("SAFETY_QUOTE_INVALID")
    valuation = facts.get("valuation")
    raw_marks = valuation.get("marks", []) if isinstance(valuation, Mapping) else []
    age_limit = min(quote_age_limit(original), quote_age_limit(current_policy))
    marks_by_id = {}
    for mark in raw_marks:
        if not isinstance(mark, Mapping):
            raise SafetyContractError("SAFETY_QUOTE_INVALID")
        instrument_id = mark.get("instrument_id")
        if instrument_id in marks_by_id:
            raise SafetyContractError("SAFETY_QUOTE_INVALID")
        if instrument_id in required:
            marks_by_id[instrument_id] = {
                "instrument_id": instrument_id,
                "as_of": mark.get("event_time"),
                "max_age_seconds": age_limit,
            }
    if set(marks_by_id) != set(required):
        raise SafetyContractError("SAFETY_QUOTE_COVERAGE_INVALID")
    snapshot_lots = snapshot.get("lots")
    if not isinstance(snapshot_lots, list):
        raise SafetyContractError("SAFETY_OBSERVATION_INVALID")
    held_ids = sorted({
        lot.get("instrument_id") for lot in snapshot_lots
        if isinstance(lot, Mapping) and type(lot.get("quantity")) is int and lot["quantity"] > 0
    })
    if held_ids != required:
        raise SafetyContractError("SAFETY_QUOTE_COVERAGE_INVALID")

    clock = {
        "lower": facts.get("clock_lower"),
        "upper": facts.get("clock_upper"),
        "origin": facts.get("clock_origin"),
    }
    observation = {
        "kind": "SAFE_OBSERVATION",
        "clock": clock,
        "boot_epoch": boot_epoch,
        "account_id": contract["account_id"],
        "profile_id": contract["profile_id"],
        "configuration_digest": contract["configuration_digest"],
        "risk_policy_version": risk_policy_version,
        "risk_policy_digest": sha256_json(current_policy),
        "policy_snapshot": dict(current_policy),
        "ledger_version": facts.get("ledger_version"),
        "input_digest": inputs.digest,
        "high_water_mark": high_water_mark,
        "required_valuation_instrument_ids": required,
        "rule_results": rule_results,
        "quote_marks": [marks_by_id[key] for key in sorted(marks_by_id)],
        "scheduler": {
            "plan_state": scheduler.get("plan_state"),
            "process_state": scheduler.get("process_state"),
            "new_enabled": snapshot.get("new_enabled"),
            "hard_lock": snapshot.get("hard_lock"),
            "timing_pending": snapshot.get("timing_pending"),
        },
        "guard": {"epoch": f"epoch-{guard_epoch}", "current": True},
    }
    try:
        daily_reference = daily_reference_from_facts(facts)
    except ValueError as exc:
        raise SafetyContractError("SAFETY_DAILY_REFERENCE_INVALID") from exc
    if daily_reference is not None:
        observation["daily_reference"] = daily_reference
    return observation


def previous_safe_observation(history: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    if not history or history[-1].get("kind") == "RESET":
        return None
    item = history[-1]
    observation = item.get("observation")
    return observation if isinstance(observation, Mapping) else None


def verified_lock_snapshot(lock_store: Any, lock_id: str) -> dict[str, Any]:
    """Read SAFE15 contract/history only through the frozen store verifiers."""
    if not isinstance(lock_id, str) or not lock_id.startswith(SAFE_LOCK_PREFIX):
        raise SafetyContractError("SAFETY_LOCK_REQUIRED")
    profile_lease = getattr(lock_store, "_profile_lease", None)
    if type(profile_lease) is not ProfileLease:
        raise ProfileLeaseError("PROFILE_LEASE_REQUIRED", "SAFE15 read requires the original profile Lease")
    with profile_lease.operation():
        with profile_lease.sqlite_connection_scope():
            with closing(lock_store._connect_readonly()) as db:
                db.execute("BEGIN")
                row = db.execute("SELECT * FROM risk_lock WHERE lock_id=?", (lock_id,)).fetchone()
                if row is None:
                    raise SafetyContractError("LOCK_NOT_FOUND")
                contract, contract_digest = lock_store._verified_safety_contract(db, lock_id)
                lock_store._verify_safe_lock_trigger(db, row, contract)
                triggered_at = lock_store._verified_safe_trigger_time(db, row, contract)
                history, head = lock_store._verified_safe_history(
                    db, lock_id, contract, triggered_at
                )
                lock = dict(row)
    return {
        "lock": lock,
        "contract": contract,
        "contract_digest": contract_digest,
        "triggered_at": triggered_at.isoformat(),
        "history": history,
        "proof_head": head,
    }


def activate_confirmed_policy_for_round(
    *,
    store: Any,
    account_id: str,
    round_key: str,
    scheduler: Any,
    profile_lease: ProfileLease,
    commit_guard: Any,
    confirmation_cutoff_at: str,
) -> dict[str, Any] | None:
    """Apply a saved approval only for the scheduler's persisted new task.

    The caller supplies the original RiskPolicyStore, account owner, scheduler,
    and profile lease.  This helper never creates or resumes a task and never
    writes scheduler or lock state.  Retrying the same task key is delegated to
    the store's durable application receipt.
    """
    from aq_next.execution.risk_policy_store import RiskPolicyStore, RiskPolicyStoreError

    if (type(store) is not RiskPolicyStore
            or type(profile_lease) is not ProfileLease
            or getattr(store, "_profile_lease", None) is not profile_lease
            or not callable(commit_guard)
            or not isinstance(account_id, str) or not account_id
            or not isinstance(round_key, str) or not round_key
            or type(confirmation_cutoff_at) is not str):
        raise RiskPolicyStoreError("RISK_POLICY_ROUND_OWNER_MISMATCH")
    try:
        profile_lease.assert_owner()
        state = scheduler.status()
        emergency = scheduler.emergency_stop_status()
    except Exception as exc:
        raise RiskPolicyStoreError("RISK_POLICY_ROUND_OWNER_UNAVAILABLE") from exc
    if (type(state) is not dict or type(emergency) is not dict
            or type(emergency.get("active")) is not bool):
        raise RiskPolicyStoreError("RISK_POLICY_ROUND_OWNER_UNAVAILABLE")
    # A stopped/paused/emergency-held run cannot consume the pending version.
    # Returning a hold result keeps it visible for the next legal round; no new
    # scheduler task is created here.
    if (emergency["active"] or state.get("emergency_stop") is not None
            or state.get("plan_state") != "ACTIVE"):
        return {
            "status": "HELD",
            "reason_code": (
                "PAPER_EMERGENCY_STOP_ACTIVE" if emergency["active"]
                or state.get("emergency_stop") is not None
                else "SCHEDULE_NOT_ACTIVE"
            ),
            "pending": store.activation_status(account_id).get("pending"),
        }
    task = state.get("last_task")
    if (type(task) is not dict or task.get("task_key") != round_key
            or task.get("status") != "RUNNING"
            or task.get("clock_lower") != confirmation_cutoff_at):
        raise RiskPolicyStoreError("RISK_POLICY_ROUND_OWNER_MISMATCH")
    # Serialize the policy version switch against the original Coordinator's
    # Ledger commits. The same Session/Lease owns both sides of that guard.
    with commit_guard():
        result = store.apply_pending_for_round(
            account_id, round_key,
            confirmation_cutoff_at=task["clock_lower"],
        )
    return result

