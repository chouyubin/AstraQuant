from __future__ import annotations

import copy
import json

import pytest

from aq_next.execution.daily_decision_valuation import (
    DAILY_DECISION_VALUATION_CONTRACT,
)
from aq_next.execution.daily_open_policy import daily_policy_from_config
from aq_next.paper_account_config import PaperAccountConfigError, _canonical
from aq_next.paper_daily_execution_bundle import (
    DAILY_EXECUTION_BUNDLE_ERROR,
    DAILY_EXECUTION_BUNDLE_SCHEMA,
    _cold_rebuild_daily_policy,
    build_daily_execution_bundle,
    validate_daily_execution_bundle,
)
from aq_next.paper_profile import policy_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import LedgerError, PAPER_DAILY_BAR_SOURCE_CONTRACT_ID


POLICY_ID = "paper-daily-config7-test"
SYMBOLS = ["000001.SZ", "600000.SH"]
SOURCE_IDS = [PAPER_DAILY_BAR_SOURCE_CONTRACT_ID]
RISK = {
    "max_position_lots": 1,
    "max_cash_fraction": "0.20",
    "minimum_listing_calendar_months": 12,
}


def _policy():
    return daily_policy_from_config(
        policy_id=POLICY_ID,
        known_at="2026-11-02T00:00:00+08:00",
        instruments=tuple(SYMBOLS),
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=tuple(SOURCE_IDS),
        max_order_quantity=100_000,
        max_position_lots=1,
        max_cash_fraction="0.20",
        minimum_listing_calendar_months=12,
    )


def _afterclose_research_schedule() -> dict:
    return (
        ScheduleManifest(
            schedule_id="daily-research-afterclose",
            version=1,
            calendar_id="CN_TRADING_CALENDAR@1",
            trading_days=("2026-11-02", "2026-11-03", "2026-11-04"),
            run_times=("15:10:00",),
            window_start="15:00:00",
            window_end="15:20:00",
            freeze_time="15:30:00",
            max_lateness_seconds=60,
            max_clock_uncertainty_seconds=1,
            timezone="Asia/Shanghai",
            schema="AQN-PAPER-SCHEDULE/1",
        )
        .validated()
        .body()
    )


def _arguments() -> dict:
    return {
        "policy_id": POLICY_ID,
        "policy_digest": policy_binding_digest(_policy().manifest()),
        "symbols": list(SYMBOLS),
        "schedule": _afterclose_research_schedule(),
        "selected_source_ids": list(SOURCE_IDS),
        "risk": dict(RISK),
    }


def _assert_invalid(**overrides) -> None:
    arguments = _arguments()
    arguments.update(overrides)
    with pytest.raises(PaperAccountConfigError) as error:
        validate_daily_execution_bundle(arguments.pop("value", None), **arguments)
    assert error.value.code == DAILY_EXECUTION_BUNDLE_ERROR


def test_build_and_cold_validate_afterclose_research_schedule() -> None:
    policy = _policy()
    bundle = build_daily_execution_bundle(policy)

    assert set(bundle) == {
        "schema",
        "policy_manifest",
        "decision_valuation_contract_id",
        "risk_window_clock",
    }
    assert bundle["schema"] == DAILY_EXECUTION_BUNDLE_SCHEMA
    assert bundle["decision_valuation_contract_id"] == (
        DAILY_DECISION_VALUATION_CONTRACT
    )
    assert bundle["risk_window_clock"] == "TARGET_DAY_OPEN"
    assert bundle["policy_manifest"] == json.loads(
        json.dumps(policy.manifest(), ensure_ascii=True, allow_nan=False)
    )

    encoded = json.dumps(bundle, ensure_ascii=True, sort_keys=True, allow_nan=False)
    validated = validate_daily_execution_bundle(
        json.loads(encoded), **_arguments()
    )
    assert validated == bundle
    assert validated["policy_manifest"]["implementation"] == (
        "paper-default-policy/10"
    )
    assert _arguments()["schedule"]["run_times"] == ["15:10:00"]


def test_cold_rebuild_returns_fresh_block_and_revalidates_changed_input() -> None:
    manifest = json.loads(_canonical(_policy().manifest()))
    expected_block = copy.deepcopy(manifest["daily_open_simulation"])

    policy, block = _cold_rebuild_daily_policy(manifest)
    assert block == expected_block

    block["source_provider_contract_ids"].append("test-only-mutation")
    assert manifest["daily_open_simulation"] == expected_block
    assert json.loads(policy.daily_open_json) == expected_block

    _policy_result, next_block = _cold_rebuild_daily_policy(manifest)
    assert next_block == expected_block
    assert next_block is not block

    manifest["daily_open_simulation"]["participation_rate"] = "x"
    with pytest.raises(LedgerError):
        _cold_rebuild_daily_policy(manifest)


def test_rejects_wrong_policy_identity() -> None:
    policy = _policy()
    bundle = build_daily_execution_bundle(policy)

    _assert_invalid(value=bundle, policy_id="paper-daily-other")
    _assert_invalid(value=bundle, policy_digest="0" * 64)


def test_rejects_wrong_sources_or_symbols() -> None:
    bundle = build_daily_execution_bundle(_policy())

    _assert_invalid(value=bundle, selected_source_ids=["wrong-daily-source/1"])
    _assert_invalid(value=bundle, selected_source_ids=SOURCE_IDS + SOURCE_IDS)
    _assert_invalid(value=bundle, symbols=list(reversed(SYMBOLS)))
    _assert_invalid(value=bundle, symbols=SYMBOLS[:1])


def test_rejects_old_minute_implementation_mixed_into_manifest() -> None:
    bundle = build_daily_execution_bundle(_policy())
    mixed = copy.deepcopy(bundle)
    mixed["policy_manifest"]["implementation"] = "paper-default-policy/7"

    _assert_invalid(value=mixed)


def test_rejects_changed_valuation_contract_or_clock() -> None:
    bundle = build_daily_execution_bundle(_policy())

    changed_contract = copy.deepcopy(bundle)
    changed_contract["decision_valuation_contract_id"] = (
        "AQN-PAPER-DAILY-DECISION-VALUATION/2"
    )
    _assert_invalid(value=changed_contract)

    changed_clock = copy.deepcopy(bundle)
    changed_clock["risk_window_clock"] = "MINUTE_SESSION"
    _assert_invalid(value=changed_clock)


def test_rejects_explicit_risk_mismatch_without_adding_defaults() -> None:
    bundle = build_daily_execution_bundle(_policy())

    _assert_invalid(value=bundle, risk={"max_cash_fraction": "0.25"})
    _assert_invalid(value=bundle, risk={"unknown_risk_field": "1"})
