"""Pure validation helpers for the opt-in 15-minute risk recovery contract.

This module has no storage, clock, account, or network authority.  Its job is
to keep the two existing stores on one closed vocabulary and one proof rule.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from typing import Any, Mapping

from aq_next.execution.daily_risk_reference import validate_daily_reference


CONTRACT_ID = "AQN-RISK-SAFE-REDUCE-15M/1"
RECOVERY_CONTRACT_KEY = "recovery_contract"
RECOVERY_CONTRACT_KEYS = frozenset({"contract_id", "enabled"})
SAFE_LOCK_PREFIX = "risk-lock-safe15-"
WINDOW_SECONDS = 900
TARGET_SAMPLE_SECONDS = 60
MAX_GAP_SECONDS = 90
MAX_QUOTE_AGE_DEFAULT_SECONDS = 300

SAFETY_CONTRACT_KEYS = frozenset(
    {
        "contract_id",
        "account_id",
        "profile_id",
        "configuration_digest",
        "risk_policy_version",
        "risk_policy_digest",
        "policy_snapshot",
        "trigger_input_digest",
        "high_water_mark_baseline",
    }
)
OBSERVATION_KEYS = frozenset(
    {
        "kind",
        "clock",
        "boot_epoch",
        "account_id",
        "profile_id",
        "configuration_digest",
        "risk_policy_version",
        "risk_policy_digest",
        "policy_snapshot",
        "ledger_version",
        "input_digest",
        "high_water_mark",
        "required_valuation_instrument_ids",
        "rule_results",
        "quote_marks",
        "scheduler",
        "guard",
    }
)
RULE_RESULT_KEYS = frozenset(
    {"policy", "rule_id", "rule_key", "metric_value", "threshold", "triggered", "basis"}
)
QUOTE_MARK_KEYS = frozenset({"instrument_id", "as_of", "max_age_seconds"})
RESET_KEYS = frozenset(
    {"kind", "contract_id", "lock_id", "account_id", "profile_id", "configuration_digest", "reason_code"}
)
RESET_REASONS = frozenset(
    {
        "OBSERVATION_UNAVAILABLE",
        "CLOCK_UNTRUSTED",
        "CLOCK_REGRESSION",
        "OBSERVATION_GAP",
        "BOOT_CHANGED",
        "POLICY_CHANGED",
        "CONFIG_CHANGED",
        "LEDGER_CHANGED",
        "HIGH_WATER_MARK_CHANGED",
        "PAUSED",
        "STOPPED",
        "HARD_LOCK",
        "TIMING_PENDING",
        "QUOTE_MISSING",
        "QUOTE_STALE",
        "GUARD_FAILED",
        "CONTRACT_DISABLED",
        "DAILY_REFERENCE_CHANGED",
    }
)
RELEASE_EVIDENCE_KEYS = frozenset(
    {
        "kind",
        "proof_head",
        "observation",
        "input_digest",
        "risk_policy_version",
        "risk_policy_digest",
        "configuration_digest",
        "ledger_version",
    }
)
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@+-]{0,255}$")


class SafetyContractError(ValueError):
    """Stable, non-sensitive validation failure for the opt-in proof path."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def fail(code: str) -> None:
    raise SafetyContractError(code)


def canonical_json(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError):
        fail("SAFETY_FACT_INVALID")


def sha256_json(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def valid_digest(value: Any) -> bool:
    return isinstance(value, str) and _HEX64.fullmatch(value) is not None


def require_digest(value: Any, code: str = "SAFETY_FACT_INVALID") -> str:
    if not valid_digest(value):
        fail(code)
    return value


def require_identifier(value: Any, code: str = "SAFETY_FACT_INVALID") -> str:
    if not isinstance(value, str) or _IDENTIFIER.fullmatch(value) is None:
        fail(code)
    return value


def require_positive_int(value: Any, code: str = "SAFETY_FACT_INVALID", *, zero: bool = False) -> int:
    if type(value) is not int or value < (0 if zero else 1):
        fail(code)
    return value


def require_decimal(value: Any, code: str = "SAFETY_FACT_INVALID", *, positive: bool = False) -> Decimal:
    if not isinstance(value, str):
        fail(code)
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError):
        fail(code)
    if not parsed.is_finite() or (positive and parsed <= 0):
        fail(code)
    return parsed


def parse_instant(value: Any, code: str = "SAFETY_FACT_INVALID") -> datetime:
    if not isinstance(value, str) or not value:
        fail(code)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        fail(code)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        fail(code)
    return parsed.astimezone(timezone.utc)


def validate_recovery_contract(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != RECOVERY_CONTRACT_KEYS:
        fail("RISK_POLICY_FIELD_INVALID")
    if value.get("contract_id") != CONTRACT_ID or type(value.get("enabled")) is not bool:
        fail("RISK_POLICY_FIELD_INVALID")
    return {"contract_id": CONTRACT_ID, "enabled": value["enabled"]}


def validate_policy_snapshot(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or not {"mode", "rules"}.issubset(value) or set(value) - {"mode", "rules", RECOVERY_CONTRACT_KEY}:
        fail("SAFETY_POLICY_INVALID")
    if not isinstance(value["mode"], str) or value["mode"] not in {"NORMAL", "REDUCE_ONLY", "RESEARCH_ONLY"} or not isinstance(value["rules"], dict):
        fail("SAFETY_POLICY_INVALID")
    if any(not isinstance(key, str) for key in value["rules"]):
        fail("SAFETY_POLICY_INVALID")
    if RECOVERY_CONTRACT_KEY in value:
        try:
            validate_recovery_contract(value[RECOVERY_CONTRACT_KEY])
        except SafetyContractError:
            fail("SAFETY_POLICY_INVALID")
    return value


def recovery_enabled(snapshot: Mapping[str, Any]) -> bool:
    marker = snapshot.get(RECOVERY_CONTRACT_KEY)
    return isinstance(marker, dict) and marker.get("contract_id") == CONTRACT_ID and marker.get("enabled") is True


def _rule_enabled(snapshot: Mapping[str, Any], key: str) -> Mapping[str, Any] | None:
    rules = snapshot.get("rules")
    setting = rules.get(key) if isinstance(rules, dict) else None
    if setting is None:
        return None
    if not isinstance(setting, dict) or type(setting.get("enabled")) is not bool:
        fail("SAFETY_POLICY_INVALID")
    return setting if setting["enabled"] else None


def threshold_specs(snapshot: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    """Return enabled account threshold rules with their exact configured values."""
    snapshot = validate_policy_snapshot(snapshot)
    rules = snapshot["rules"]
    result: dict[str, dict[str, str]] = {}
    rows = (
        ("R1", "net_worth_floor", "threshold", "NET_ASSET_VALUE"),
        ("R2", "profit_target", "target", None),
        ("R11", "max_daily_loss", "max_daily_loss", None),
        ("R12", "max_drawdown_pct", "max_drawdown_pct", "HIGH_WATER_MARK"),
    )
    for rule_id, key, threshold_key, fixed_basis in rows:
        setting = _rule_enabled(snapshot, key)
        if setting is None:
            continue
        threshold = setting.get(threshold_key)
        parsed = require_decimal(threshold, "SAFETY_POLICY_INVALID", positive=True)
        del parsed
        if fixed_basis is not None:
            basis = fixed_basis
        elif rule_id == "R2":
            basis = setting.get("basis", "CUMULATIVE_NET")
            if not isinstance(basis, str) or basis not in {"DAILY_NET", "DAILY_REALIZED", "CUMULATIVE_NET"}:
                fail("SAFETY_POLICY_INVALID")
        else:
            profit = rules.get("profit_target")
            basis = "DAILY_REALIZED" if isinstance(profit, dict) and profit.get("basis") == "DAILY_REALIZED" else "DAILY_NET"
        result[rule_id] = {"rule_key": key, "threshold": threshold, "basis": basis}
    return result


def thresholds_not_relaxed(original: Mapping[str, Any], current: Mapping[str, Any]) -> None:
    original_specs = threshold_specs(original)
    current_specs = threshold_specs(current)
    for rule_id, before in original_specs.items():
        after = current_specs.get(rule_id)
        if after is None or after["basis"] != before["basis"]:
            fail("SAFETY_THRESHOLD_RELAXED")
        old_value = require_decimal(before["threshold"], "SAFETY_POLICY_INVALID", positive=True)
        new_value = require_decimal(after["threshold"], "SAFETY_POLICY_INVALID", positive=True)
        if (rule_id == "R1" and new_value < old_value) or (
            rule_id in {"R2", "R11", "R12"} and new_value > old_value
        ):
            fail("SAFETY_THRESHOLD_RELAXED")


def quote_age_limit(snapshot: Mapping[str, Any]) -> int:
    rules = snapshot.get("rules") or {}
    value = rules.get("max_quote_age_s", MAX_QUOTE_AGE_DEFAULT_SECONDS)
    return require_positive_int(value, "SAFETY_POLICY_INVALID")


def validate_safety_contract(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != SAFETY_CONTRACT_KEYS:
        fail("SAFETY_CONTRACT_INVALID")
    if value.get("contract_id") != CONTRACT_ID:
        fail("SAFETY_CONTRACT_INVALID")
    account_id = require_identifier(value.get("account_id"), "SAFETY_CONTRACT_INVALID")
    profile_id = require_identifier(value.get("profile_id"), "SAFETY_CONTRACT_INVALID")
    require_digest(value.get("configuration_digest"), "SAFETY_CONTRACT_INVALID")
    require_positive_int(value.get("risk_policy_version"), "SAFETY_CONTRACT_INVALID")
    require_digest(value.get("risk_policy_digest"), "SAFETY_CONTRACT_INVALID")
    snapshot = validate_policy_snapshot(value.get("policy_snapshot"))
    if sha256_json(snapshot) != value["risk_policy_digest"]:
        fail("SAFETY_CONTRACT_INVALID")
    require_digest(value.get("trigger_input_digest"), "SAFETY_CONTRACT_INVALID")
    require_decimal(value.get("high_water_mark_baseline"), "SAFETY_CONTRACT_INVALID", positive=True)
    # A safety contract is selected only while its stored policy explicitly enables it.
    if not recovery_enabled(snapshot):
        fail("SAFETY_CONTRACT_INVALID")
    if not threshold_specs(snapshot):
        fail("SAFETY_CONTRACT_INVALID")
    result = dict(value)
    result["account_id"] = account_id
    result["profile_id"] = profile_id
    return result


def _triggered(rule_id: str, metric: Decimal, threshold: Decimal) -> bool:
    if rule_id == "R1":
        return metric <= threshold
    if rule_id == "R2":
        return metric >= threshold
    if rule_id == "R11":
        return metric <= -threshold
    if rule_id == "R12":
        return metric >= threshold
    fail("SAFETY_RULE_INVALID")


def _expected_rule_rows(snapshot: Mapping[str, Any], policy: str) -> dict[tuple[str, str], dict[str, str]]:
    specs = threshold_specs(snapshot)
    return {(policy, rule_id): spec for rule_id, spec in specs.items()}


def validate_safe_observation(
    observation: Any,
    contract: Mapping[str, Any],
    *,
    current_policy: Mapping[str, Any],
    current_policy_version: int,
) -> dict[str, Any]:
    if not isinstance(observation, dict) or set(observation) not in (
        OBSERVATION_KEYS, OBSERVATION_KEYS | {"daily_reference"},
    ):
        fail("SAFETY_OBSERVATION_INVALID")
    if observation.get("kind") != "SAFE_OBSERVATION":
        fail("SAFETY_OBSERVATION_INVALID")
    contract = validate_safety_contract(dict(contract))
    original = validate_policy_snapshot(contract["policy_snapshot"])
    current_policy = validate_policy_snapshot(dict(current_policy))
    if not recovery_enabled(current_policy):
        fail("SAFETY_CONTRACT_DISABLED")
    thresholds_not_relaxed(original, current_policy)
    if observation.get("account_id") != contract["account_id"] or observation.get("profile_id") != contract["profile_id"]:
        fail("SAFETY_BINDING_MISMATCH")
    require_digest(observation.get("configuration_digest"), "SAFETY_OBSERVATION_INVALID")
    if type(observation.get("risk_policy_version")) is not int or observation["risk_policy_version"] != current_policy_version:
        fail("SAFETY_POLICY_STALE")
    if type(current_policy_version) is not int or current_policy_version < contract["risk_policy_version"]:
        fail("SAFETY_POLICY_STALE")
    require_digest(observation.get("risk_policy_digest"), "SAFETY_OBSERVATION_INVALID")
    if sha256_json(current_policy) != observation["risk_policy_digest"] or canonical_json(current_policy) != canonical_json(observation["policy_snapshot"]):
        fail("SAFETY_POLICY_STALE")
    if sha256_json(original) != contract["risk_policy_digest"]:
        fail("SAFETY_CONTRACT_INVALID")
    require_positive_int(observation.get("ledger_version"), "SAFETY_OBSERVATION_INVALID", zero=True)
    require_digest(observation.get("input_digest"), "SAFETY_OBSERVATION_INVALID")
    high = require_decimal(observation.get("high_water_mark"), "SAFETY_OBSERVATION_INVALID", positive=True)
    baseline = require_decimal(contract["high_water_mark_baseline"], "SAFETY_CONTRACT_INVALID", positive=True)
    if high < baseline:
        fail("SAFETY_HIGH_WATER_MARK_INVALID")

    clock = observation.get("clock")
    if not isinstance(clock, dict) or set(clock) != {"lower", "upper", "origin"}:
        fail("SAFETY_CLOCK_INVALID")
    lower = parse_instant(clock.get("lower"), "SAFETY_CLOCK_INVALID")
    upper = parse_instant(clock.get("upper"), "SAFETY_CLOCK_INVALID")
    if lower > upper:
        fail("SAFETY_CLOCK_INVALID")
    require_identifier(clock.get("origin"), "SAFETY_CLOCK_INVALID")
    require_identifier(observation.get("boot_epoch"), "SAFETY_CLOCK_INVALID")

    required = observation.get("required_valuation_instrument_ids")
    quotes = observation.get("quote_marks")
    if not isinstance(required, list) or not isinstance(quotes, list):
        fail("SAFETY_QUOTE_INVALID")
    required_ids = [require_identifier(item, "SAFETY_QUOTE_INVALID") for item in required]
    if len(required_ids) != len(set(required_ids)):
        fail("SAFETY_QUOTE_INVALID")
    quote_by_id: dict[str, dict[str, Any]] = {}
    daily_reference = observation.get("daily_reference")
    daily_close = None
    if "daily_reference" in observation:
        try:
            daily_close = validate_daily_reference(
                daily_reference, required_ids=required_ids, lower=lower, upper=upper,
            )
        except ValueError as exc:
            raise SafetyContractError("SAFETY_DAILY_REFERENCE_INVALID") from exc
    quote_limit = min(quote_age_limit(original), quote_age_limit(current_policy))
    for quote in quotes:
        if not isinstance(quote, dict) or set(quote) != QUOTE_MARK_KEYS:
            fail("SAFETY_QUOTE_INVALID")
        instrument_id = require_identifier(quote.get("instrument_id"), "SAFETY_QUOTE_INVALID")
        if instrument_id in quote_by_id:
            fail("SAFETY_QUOTE_INVALID")
        as_of = parse_instant(quote.get("as_of"), "SAFETY_QUOTE_INVALID")
        max_age = require_positive_int(quote.get("max_age_seconds"), "SAFETY_QUOTE_INVALID")
        age = (upper - as_of).total_seconds()
        if (as_of > lower or age < 0 or max_age > quote_limit
                or daily_close is None and age > max_age
                or daily_close is not None and as_of != daily_close):
            fail("SAFETY_QUOTE_STALE")
        quote_by_id[instrument_id] = {"as_of": quote["as_of"], "max_age_seconds": max_age}
    if set(required_ids) != set(quote_by_id):
        fail("SAFETY_QUOTE_COVERAGE_INVALID")

    expected = _expected_rule_rows(original, "ORIGINAL") | _expected_rule_rows(current_policy, "CURRENT")
    rule_results = observation.get("rule_results")
    if not isinstance(rule_results, list) or len(rule_results) != len(expected):
        fail("SAFETY_RULE_COVERAGE_INVALID")
    seen: set[tuple[str, str]] = set()
    for row in rule_results:
        if not isinstance(row, dict) or set(row) != RULE_RESULT_KEYS:
            fail("SAFETY_RULE_INVALID")
        policy = row.get("policy")
        rule_id = row.get("rule_id")
        if not isinstance(policy, str) or not isinstance(rule_id, str):
            fail("SAFETY_RULE_COVERAGE_INVALID")
        key = (policy, rule_id)
        spec = expected.get(key)
        if policy not in {"ORIGINAL", "CURRENT"} or spec is None or key in seen:
            fail("SAFETY_RULE_COVERAGE_INVALID")
        seen.add(key)
        if row.get("rule_key") != spec["rule_key"] or row.get("basis") != spec["basis"]:
            fail("SAFETY_RULE_BASIS_INVALID")
        if row.get("threshold") != spec["threshold"]:
            fail("SAFETY_RULE_THRESHOLD_INVALID")
        metric = require_decimal(row.get("metric_value"), "SAFETY_RULE_INVALID")
        threshold = require_decimal(row.get("threshold"), "SAFETY_RULE_INVALID", positive=True)
        if type(row.get("triggered")) is not bool or row["triggered"] is not _triggered(rule_id, metric, threshold):
            fail("SAFETY_RULE_RESULT_INVALID")
        if row["triggered"]:
            fail("SAFETY_THRESHOLD_ACTIVE")
    if seen != set(expected):
        fail("SAFETY_RULE_COVERAGE_INVALID")

    scheduler = observation.get("scheduler")
    if not isinstance(scheduler, dict) or set(scheduler) != {"plan_state", "process_state", "new_enabled", "hard_lock", "timing_pending"}:
        fail("SAFETY_GUARD_INVALID")
    if (
        scheduler.get("plan_state") != "ACTIVE"
        or scheduler.get("process_state") != "RUNNING"
        or scheduler.get("new_enabled") is not True
        or type(scheduler.get("hard_lock")) is not bool
        or type(scheduler.get("timing_pending")) is not bool
        or scheduler["hard_lock"]
        or scheduler["timing_pending"]
    ):
        fail("SAFETY_GUARD_BLOCKED")
    guard = observation.get("guard")
    if not isinstance(guard, dict) or set(guard) != {"epoch", "current"}:
        fail("SAFETY_GUARD_INVALID")
    require_identifier(guard.get("epoch"), "SAFETY_GUARD_INVALID")
    if guard.get("current") is not True:
        fail("SAFETY_GUARD_BLOCKED")

    return {
        "observation": observation,
        "lower": lower,
        "upper": upper,
        "origin": clock["origin"],
        "fingerprint": {
            "boot_epoch": observation["boot_epoch"],
            "account_id": observation["account_id"],
            "profile_id": observation["profile_id"],
            "configuration_digest": observation["configuration_digest"],
            "risk_policy_version": observation["risk_policy_version"],
            "risk_policy_digest": observation["risk_policy_digest"],
            "ledger_version": observation["ledger_version"],
            "high_water_mark": observation["high_water_mark"],
            "clock_origin": clock["origin"],
            "guard_epoch": guard["epoch"],
            **({"daily_reference_digest": daily_reference["reference_digest"]}
               if daily_reference is not None else {}),
            "required_valuation_instrument_ids": sorted(required_ids),
        },
    }


def validate_reset_observation(observation: Any, contract: Mapping[str, Any], lock_id: str) -> dict[str, Any]:
    contract = validate_safety_contract(dict(contract))
    if not isinstance(observation, dict) or set(observation) != RESET_KEYS:
        fail("SAFETY_RESET_INVALID")
    if (
        observation.get("kind") != "RESET"
        or observation.get("contract_id") != CONTRACT_ID
        or observation.get("lock_id") != lock_id
        or observation.get("account_id") != contract["account_id"]
        or observation.get("profile_id") != contract["profile_id"]
        or observation.get("configuration_digest") != contract["configuration_digest"]
        or not isinstance(observation.get("reason_code"), str)
        or observation.get("reason_code") not in RESET_REASONS
    ):
        fail("SAFETY_RESET_INVALID")
    return observation


def transition_is_contiguous(previous: Mapping[str, Any], current: Mapping[str, Any]) -> bool:
    if previous["origin"] != current["origin"]:
        return False
    if current["lower"] < previous["lower"] or current["upper"] < previous["upper"]:
        return False
    return (current["upper"] - previous["lower"]).total_seconds() <= MAX_GAP_SECONDS


def same_streak(previous: Mapping[str, Any], current: Mapping[str, Any]) -> bool:
    return previous["fingerprint"] == current["fingerprint"]


def qualifies_streak(first: Mapping[str, Any], last: Mapping[str, Any]) -> bool:
    return (last["lower"] - first["upper"]).total_seconds() >= WINDOW_SECONDS

