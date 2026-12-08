"""Pure ACCOUNT-CONFIG/7 daily execution bundle construction and validation.

This module validates static bundle, policy, schedule, symbol, source and
optional risk projections only. It does not read runtime registries, accounts,
models or credentials, and it never grants readiness or execution authority.
"""

from __future__ import annotations

from datetime import datetime
import json
from typing import Any, Mapping, Sequence

from aq_next.execution.daily_decision_valuation import (
    DAILY_DECISION_VALUATION_CONTRACT,
)
from aq_next.execution.daily_open_policy import daily_policy_from_manifest
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.paper_account_config import (
    PaperAccountConfigError,
    _RISK_FIELDS,
    _SCHEDULE_FIELDS,
    _SYMBOL,
    _canonical,
    _digest,
    _identifier,
    _risk_envelope,
    _risk_field,
    _validate_listing_age_risk_projection,
)
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import SHANGHAI


DAILY_EXECUTION_BUNDLE_SCHEMA = "AQN-PAPER-DAILY-EXECUTION-BUNDLE/1"
DAILY_EXECUTION_BUNDLE_ERROR = "ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID"
DAILY_POLICY_IMPLEMENTATION = "paper-default-policy/10"
RISK_WINDOW_CLOCK = "TARGET_DAY_OPEN"

_BUNDLE_FIELDS = frozenset(
    {
        "schema",
        "policy_manifest",
        "decision_valuation_contract_id",
        "risk_window_clock",
    }
)



def _cold_rebuild_daily_policy(manifest: object) -> tuple[PaperDefaultPolicy, dict[str, Any]]:
    if (
        type(manifest) is not dict
        or manifest.get("implementation") != DAILY_POLICY_IMPLEMENTATION
    ):
        raise ValueError("manifest is not daily /10")

    # ``daily_policy_from_manifest`` is the original strict cold-decode path
    # built on ``paper_default_policy_from_manifest`` plus this capability
    # check; it refuses any financial/rule reconstruction drift.
    policy = daily_policy_from_manifest(manifest)
    if type(policy) is not PaperDefaultPolicy or type(policy.daily_open_json) is not str:
        raise ValueError("daily policy cold rebuild mismatch")
    # The strict daily decoder above already validates the capability block
    # and the full rebuilt manifest. Parse its canonical value into a fresh
    # result instead of repeating those same pure checks on the same input.
    block = json.loads(policy.daily_open_json)
    if type(block) is not dict:
        raise ValueError("daily open contract mismatch")
    return policy, block


def build_daily_execution_bundle(policy: object) -> dict[str, Any]:
    """Build the strict four-key daily bundle from one real daily /10 policy."""
    try:
        if type(policy) is not PaperDefaultPolicy:
            raise ValueError("paper default policy required")

        # JSON round-trip creates the canonical deep copy and rejects tuples,
        # custom objects and non-finite values before anything is returned.
        manifest = json.loads(_canonical(policy.manifest()))
        _cold_rebuild_daily_policy(manifest)

        return {
            "schema": DAILY_EXECUTION_BUNDLE_SCHEMA,
            "policy_manifest": manifest,
            "decision_valuation_contract_id": DAILY_DECISION_VALUATION_CONTRACT,
            "risk_window_clock": RISK_WINDOW_CLOCK,
        }
    except PaperAccountConfigError as exc:
        if exc.code == DAILY_EXECUTION_BUNDLE_ERROR:
            raise
        raise PaperAccountConfigError(DAILY_EXECUTION_BUNDLE_ERROR) from exc
    except Exception as exc:  # noqa: BLE001 - keep helper internals private
        raise PaperAccountConfigError(DAILY_EXECUTION_BUNDLE_ERROR) from exc


def _validated_schedule(schedule: object) -> dict[str, Any]:
    if type(schedule) is not dict or set(schedule) != _SCHEDULE_FIELDS:
        raise ValueError("invalid schedule")

    # ScheduleManifest.body() emits JSON lists, so the supplied JSON mapping
    # must equal the validated body after tuple conversion inside construction.
    manifest = ScheduleManifest(
        schedule_id=schedule["schedule_id"],
        version=schedule["version"],
        calendar_id=schedule["calendar_id"],
        trading_days=tuple(schedule["trading_days"]),
        run_times=tuple(schedule["run_times"]),
        window_start=schedule["window_start"],
        window_end=schedule["window_end"],
        freeze_time=schedule["freeze_time"],
        max_lateness_seconds=schedule["max_lateness_seconds"],
        max_clock_uncertainty_seconds=schedule["max_clock_uncertainty_seconds"],
        timezone=schedule["timezone"],
        schema=schedule["schema"],
    ).validated()
    body = manifest.body()
    if body != schedule:
        raise ValueError("schedule body mismatch")
    return body


def _validate_symbols(symbols: object, manifest: Mapping[str, Any]) -> None:
    if (
        not isinstance(symbols, (list, tuple))
        or not symbols
        or any(
            type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None
            for symbol in symbols
        )
        or len(symbols) != len(set(symbols))
    ):
        raise ValueError("invalid configured symbols")

    rules = manifest.get("rules")
    if type(rules) is not list:
        raise ValueError("invalid policy rules")
    rule_symbols = [
        rule.get("instrument_id") if type(rule) is dict else None for rule in rules
    ]
    if rule_symbols != list(symbols):
        raise ValueError("execution instrument order mismatch")


def _validate_sources(
    selected_source_ids: object, block: Mapping[str, Any]
) -> None:
    if (
        not isinstance(selected_source_ids, (list, tuple))
        or not selected_source_ids
        or any(type(item) is not str or not item for item in selected_source_ids)
        or len(selected_source_ids) != len(set(selected_source_ids))
    ):
        raise ValueError("invalid selected source ids")

    sources = block.get("source_provider_contract_ids")
    if type(sources) not in (list, tuple) or list(selected_source_ids) != list(sources):
        raise ValueError("execution source order mismatch")


def _validate_risk(policy: PaperDefaultPolicy, risk: object) -> None:
    if risk is None:
        return
    if not isinstance(risk, Mapping) or set(risk) - _RISK_FIELDS:
        raise ValueError("invalid risk projection")

    envelope = _risk_envelope(risk)
    if "max_position_lots" in envelope:
        from aq_next.execution.lot_rules import board_lot_for

        rules = policy.manifest()["rules"]
        lots = {
            rule["max_position"] // board_lot_for(rule["instrument_id"]).min_quantity
            for rule in rules
        }
        projected = _risk_field(
            envelope["max_position_lots"], "max_position_lots"
        )
        if lots != {projected}:
            raise ValueError("max position projection mismatch")
    if "max_cash_fraction" in envelope:
        projected = _risk_field(
            envelope["max_cash_fraction"], "max_cash_fraction"
        )
        if projected != policy.max_cash_fraction:
            raise ValueError("cash fraction projection mismatch")
    _validate_listing_age_risk_projection(policy, envelope)


def _validate_known_at_slot(
    manifest: Mapping[str, Any], schedule: Mapping[str, Any]
) -> None:
    try:
        known_at = datetime.fromisoformat(str(manifest["known_at"]))
        first_slot = datetime.fromisoformat(
            f"{schedule['trading_days'][0]}T{schedule['run_times'][0]}"
        ).replace(tzinfo=SHANGHAI)
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("invalid research knowledge time") from exc
    if known_at.tzinfo is None or known_at > first_slot:
        raise ValueError("policy known_at is later than first research slot")


def validate_daily_execution_bundle(
    value: object,
    *,
    policy_id: str,
    policy_digest: str,
    symbols: Sequence[str],
    schedule: Mapping[str, Any],
    selected_source_ids: Sequence[str],
    risk: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate one static daily execution bundle without runtime lookups."""
    try:
        if (
            type(value) is not dict
            or set(value) != _BUNDLE_FIELDS
            or value.get("schema") != DAILY_EXECUTION_BUNDLE_SCHEMA
            or value.get("decision_valuation_contract_id")
            != DAILY_DECISION_VALUATION_CONTRACT
            or value.get("risk_window_clock") != RISK_WINDOW_CLOCK
        ):
            raise ValueError("invalid daily execution bundle shape")

        supplied = json.loads(_canonical(value))
        if supplied != value:
            raise ValueError("bundle is not canonical JSON")
        manifest = supplied["policy_manifest"]
        policy, block = _cold_rebuild_daily_policy(manifest)

        expected_policy_id = _identifier(policy_id, "policy_id")
        expected_digest = _digest(policy_digest, "policy_digest")
        if (
            policy.policy_id != expected_policy_id
            or policy_binding_digest(manifest) != expected_digest
        ):
            raise ValueError("execution policy identity mismatch")

        _validate_symbols(symbols, manifest)
        _validate_sources(selected_source_ids, block)
        _validate_risk(policy, risk)

        canonical_schedule = _validated_schedule(schedule)
        calendar_binding_digest(
            canonical_schedule["calendar_id"],
            tuple(canonical_schedule["trading_days"]),
        )
        _validate_known_at_slot(manifest, canonical_schedule)

        return {
            "schema": DAILY_EXECUTION_BUNDLE_SCHEMA,
            "policy_manifest": manifest,
            "decision_valuation_contract_id": DAILY_DECISION_VALUATION_CONTRACT,
            "risk_window_clock": RISK_WINDOW_CLOCK,
        }
    except PaperAccountConfigError as exc:
        if exc.code == DAILY_EXECUTION_BUNDLE_ERROR:
            raise
        raise PaperAccountConfigError(DAILY_EXECUTION_BUNDLE_ERROR) from exc
    except Exception as exc:  # noqa: BLE001 - keep helper internals private
        raise PaperAccountConfigError(DAILY_EXECUTION_BUNDLE_ERROR) from exc
