"""CONTROLLED D015 summaries and original SAFE15 store, not source/clock UAT."""
from copy import deepcopy
from datetime import datetime

import pytest

from aq_next.execution.daily_risk_reference import daily_reference_from_facts
from aq_next.execution.risk_safety_contract import SafetyContractError, validate_safe_observation
from aq_next.execution.risk_safety_runtime import transition_reset_reason
from test_risk_lock_safety_recovery import (
    ACCOUNT, CONFIG, _contract, _lock, _record, _safe,
)


SYMBOL = "CN.SH.600000"


def daily_safe(policy, version, second):
    observation = _safe(policy, version, second)
    observation["required_valuation_instrument_ids"] = [SYMBOL]
    observation["quote_marks"][0].update(instrument_id=SYMBOL, as_of="2026-09-30T15:00:00+08:00")
    metadata = {
        "contract_id": "AQN-PAPER-DAILY-RISK-OBSERVATION/1", "calendar_id": "CONTROLLED-calendar",
        "trading_days": ["2026-09-30", "2026-10-08"], "policy_id": "CONTROLLED-daily-policy",
        "market_input_day": "2026-09-30", "reference_valid_until": "2026-10-08T15:35:00+08:00",
    }
    valuation = {
        **{name: metadata[name] for name in ("calendar_id", "policy_id", "market_input_day", "reference_valid_until")},
        "daily_observation_contract_id": metadata["contract_id"], "valuation_purpose": "DAILY_RISK_OBSERVATION",
        "account_id": ACCOUNT, "ledger_version": 4, "instrument_ids": [SYMBOL],
        "marks": [{"instrument_id": SYMBOL, "provider_id": "CONTROLLED-provider",
                   "provider_contract_id": "CONTROLLED-daily/1", "raw_row_digest": "c" * 64,
                   "response_body_sha256": "d" * 64, "received_at": "2026-09-30T15:36:00+08:00"}],
    }
    facts = {
        "daily_observation": metadata, "valuation": valuation, "account_id": ACCOUNT,
        "ledger_version": 4, "clock_lower": observation["clock"]["lower"], "clock_upper": observation["clock"]["upper"],
    }
    observation["daily_reference"] = daily_reference_from_facts(facts)
    return observation


def test_original_safe15_store_counts_real_observation_intervals_without_renewing_the_daily_close(
    tmp_path, isolated_profile_lease_factory,
):
    _policy, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "risk.sqlite3")
    head = None
    for second in range(0, 841, 60):
        observation = daily_safe(policy, version, second)
        head = _record(store, lock_id, observation, head)
        assert store.safety_recovery_status(lock_id)["qualified"] is False
    # 901 lower minus the first 1-second upper is exactly 900 seconds.
    observation = daily_safe(policy, version, 901)
    _record(store, lock_id, observation, head)
    assert store.safety_recovery_status(lock_id)["qualified"] is True
    assert observation["quote_marks"][0]["as_of"] == "2026-09-30T15:00:00+08:00"
    assert store.get(lock_id)["status"] == "ACTIVE"  # qualification alone never releases
    old = deepcopy(observation)
    old.pop("daily_reference")
    with pytest.raises(SafetyContractError, match="SAFETY_QUOTE_STALE"):
        validate_safe_observation(old, _contract(policy, version), current_policy=policy, current_policy_version=version)


@pytest.mark.parametrize("change", ["expired", "renewed_quote", "missing_calendar", "missing_source"])
def test_invalid_daily_reference_cannot_make_an_old_quote_fresh(tmp_path, isolated_profile_lease_factory, change):
    _policy, _store, version, policy, _lock_id = _lock(isolated_profile_lease_factory, tmp_path / "risk.sqlite3")
    observation = daily_safe(policy, version, 0)
    if change == "expired":
        observation["clock"] = {"lower": "2026-10-08T15:35:00+08:00", "upper": "2026-10-08T15:35:01+08:00", "origin": "test-clock"}
    elif change == "renewed_quote":
        observation["quote_marks"][0]["as_of"] = observation["clock"]["lower"]
    elif change == "missing_calendar":
        observation["daily_reference"]["trading_days"] = ["2026-09-30"]
    else:
        observation["daily_reference"]["source_marks"] = []
    with pytest.raises(SafetyContractError):
        validate_safe_observation(observation, _contract(policy, version), current_policy=policy, current_policy_version=version)


def test_a_changed_daily_reference_requires_a_new_streak(tmp_path, isolated_profile_lease_factory):
    _policy, _store, version, policy, _lock_id = _lock(isolated_profile_lease_factory, tmp_path / "risk.sqlite3")
    prior = daily_safe(policy, version, 0)
    current = daily_safe(policy, version, 60)
    reason = transition_reset_reason(
        {"kind": "SAFE_OBSERVATION", "observation": prior},
        lower=datetime.fromisoformat(current["clock"]["lower"]), upper=datetime.fromisoformat(current["clock"]["upper"]),
        origin="test-clock", boot_epoch="boot-a", configuration_digest=CONFIG,
        risk_policy_version=version, risk_policy_digest=current["risk_policy_digest"],
        ledger_version=4, high_water_mark="1000.00", daily_reference_digest="e" * 64,
    )
    assert reason == "DAILY_REFERENCE_CHANGED"
    assert prior["daily_reference"]["reference_digest"] == current["daily_reference"]["reference_digest"]


@pytest.mark.parametrize("change", ["policy", "mixed_source", "future_receipt"])
def test_daily_summary_cannot_rebind_the_qualified_metadata_or_source(tmp_path, isolated_profile_lease_factory, change):
    _policy, _store, version, policy, _lock_id = _lock(isolated_profile_lease_factory, tmp_path / "risk.sqlite3")
    observation = daily_safe(policy, version, 0)
    reference = observation["daily_reference"]
    metadata = {key: reference[key] for key in reference if key not in {"source_marks", "reference_digest"}}
    valuation = {
        **{name: metadata[name] for name in ("calendar_id", "policy_id", "market_input_day", "reference_valid_until")},
        "daily_observation_contract_id": reference["contract_id"], "valuation_purpose": "DAILY_RISK_OBSERVATION",
        "account_id": ACCOUNT, "ledger_version": 4, "instrument_ids": [SYMBOL],
        "marks": deepcopy(reference["source_marks"]),
    }
    if change == "policy":
        valuation["policy_id"] = "other-policy"
    elif change == "mixed_source":
        other = dict(valuation["marks"][0], instrument_id="CN.SZ.000001", provider_id="other-provider")
        valuation["marks"].append(other)
        valuation["instrument_ids"].append(other["instrument_id"])
    else:
        valuation["marks"][0]["received_at"] = observation["clock"]["upper"]
    facts = {
        "daily_observation": metadata, "valuation": valuation, "account_id": ACCOUNT, "ledger_version": 4,
        "clock_lower": observation["clock"]["lower"], "clock_upper": observation["clock"]["upper"],
    }
    with pytest.raises(ValueError, match="DAILY_REFERENCE_INVALID"):
        daily_reference_from_facts(facts)
