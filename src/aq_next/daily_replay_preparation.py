"""DATA-only preparation for an explicitly selected CONFIG/7 daily replay."""

from __future__ import annotations

from datetime import date
import hashlib
import re
from typing import Any, Sequence

from aq_next import paper_account_config
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.persistence.ledger import daily_open_timing_block


_MAX_SELECTED_DAYS = 100
_MAX_PREPARATION_SLOTS = 10_000
_SAFE_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,95}")


class DailyReplayPreparationError(ValueError):
    """A stable, safe failure code for daily replay preparation."""

    def __init__(self, code: str) -> None:
        if _SAFE_CODE.fullmatch(code) is None:
            raise ValueError("daily replay preparation error code is invalid")
        super().__init__(code)
        self.code = code


def _raise_config_error(exc: BaseException) -> None:
    code = getattr(exc, "code", None)
    if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
        code = "ACCOUNT_CONFIG_FILE_INVALID"
    raise DailyReplayPreparationError(code) from exc


def _validated_configuration(configuration: object) -> dict[str, Any]:
    if type(configuration) is not dict:
        raise DailyReplayPreparationError("ACCOUNT_CONFIG_FILE_INVALID")
    try:
        # Use the original stored-record parser. It verifies the complete CFG/7
        # body digest, canonical body, schema, policy/calendar bindings, and
        # CONFIG/7 normalizer without consulting an account profile.
        raw = paper_account_config._canonical(configuration).encode("utf-8")
        body = paper_account_config._parse_body(raw)
    except Exception as exc:  # the original parser exposes stable .code values
        _raise_config_error(exc)
    if body.get("schema") != paper_account_config.SCHEMA_V7:
        raise DailyReplayPreparationError("ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED")
    return body


def _checked_days(market_days: object, saved_days: list[str]) -> list[str]:
    if type(market_days) not in (list, tuple) or not 1 <= len(market_days) <= _MAX_SELECTED_DAYS:
        raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_INVALID")
    selected: list[str] = []
    for value in market_days:
        if type(value) is not str:
            raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_INVALID")
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_INVALID") from exc
        if parsed.isoformat() != value:
            raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_INVALID")
        selected.append(value)
    if len(selected) != len(set(selected)):
        raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_DUPLICATE")
    if selected != sorted(selected):
        raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAYS_NOT_CHRONOLOGICAL")

    first, last = saved_days[0], saved_days[-1]
    for day in selected:
        if day in saved_days:
            continue
        if first < day < last:
            raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAY_NOT_TRADING")
        raise DailyReplayPreparationError("DAILY_REPLAY_MARKET_DAY_OUTSIDE_SAVED_CALENDAR")
    return selected


def build_daily_replay_preparation(
    configuration: dict[str, Any],
    *,
    expected_account_id: str,
    market_days: Sequence[str],
) -> dict[str, Any]:
    """Build a bounded DATA-only plan from one complete stored public CFG/7.

    The original account owner, source/model qualification, and D-034 clock
    contract are intentionally outside this API. A successful result is never
    execution authority.
    """
    body = _validated_configuration(configuration)
    try:
        paper_account_config._identifier(expected_account_id, "expected_account_id")
    except Exception as exc:
        _raise_config_error(exc)
    if body["account_id"] != expected_account_id:
        raise DailyReplayPreparationError("DAILY_REPLAY_ACCOUNT_ID_MISMATCH")

    schedule = body["schedule"]
    saved_days = schedule["trading_days"]
    selected = _checked_days(market_days, saved_days)
    run_times = schedule["run_times"]
    qualification_time = DAILY_COMPLETION_TIME.isoformat()
    if (
        schedule["window_end"] < qualification_time
        or schedule["freeze_time"] < qualification_time
        or any(run_time < qualification_time for run_time in run_times)
    ):
        raise DailyReplayPreparationError("DAILY_REPLAY_WINDOW_BEFORE_COMPLETE_BAR")
    if len(selected) * len(run_times) > _MAX_PREPARATION_SLOTS:
        raise DailyReplayPreparationError("DAILY_REPLAY_PREPARATION_SLOT_LIMIT")

    timing = daily_open_timing_block()
    policy_manifest = body["daily_execution_bundle"]["policy_manifest"]
    if (
        timing.get("policy_id") != "NEXT_TRADING_DAY_DAILY_OPEN@1"
        or timing.get("decision_not_before") != qualification_time
        or type(timing.get("price_time")) is not str
    ):
        raise DailyReplayPreparationError("DAILY_REPLAY_TIMING_CONTRACT_INVALID")

    calendar_index = {day: index for index, day in enumerate(saved_days)}
    slots: list[dict[str, Any]] = []
    for day in selected:
        index = calendar_index[day]
        if index + 1 >= len(saved_days):
            raise DailyReplayPreparationError("DAILY_REPLAY_CALENDAR_TAIL_MISSING")
        target_day = saved_days[index + 1]
        slots.append({
            "market_day": day,
            "research_slots": [
                {
                    "scheduled_time": run_time,
                    "timezone": schedule["timezone"],
                    "research_input_cutoff": {
                        "market_day": day,
                        "time": run_time,
                        "timezone": schedule["timezone"],
                    },
                }
                for run_time in run_times
            ],
            "next_trading_day_target": {
                "market_day": target_day,
                "open_time": timing["price_time"],
                "timezone": timing["timezone"],
                "timing_policy_id": timing["policy_id"],
            },
            "post_decision_settlement_dependency": {
                "market_day": target_day,
                "earliest_complete_daily_bar_time": qualification_time,
                "timezone": timing["timezone"],
                "model_research_input": False,
                "arrival_or_confirmation_promised": False,
            },
        })

    configuration_ref = {
        "schema": body["schema"],
        "digest": body["digest"],
        "account_binding": "MATCHED_EXPECTED_ACCOUNT_ID",
    }
    policy_ref = {
        "policy_id": body["policy_id"],
        "policy_digest": body["policy_digest"],
        "implementation": policy_manifest["implementation"],
    }
    calendar_ref = {
        "calendar_id": body["calendar_id"],
        "calendar_digest": body["calendar_digest"],
        "qualification": "CONFIG_BOUND_ONLY",
    }
    source_refs = list(body["daily_bar_source_provider_contract_ids"])
    schedule_ref = {
        "schedule_id": body["schedule_id"],
        "schedule_version": body["schedule_version"],
        "run_times": list(run_times),
        "window_start": schedule["window_start"],
        "window_end": schedule["window_end"],
        "freeze_time": schedule["freeze_time"],
    }
    digest_material = {
        "schema": "AQN-DAILY-REPLAY-PREPARATION-INPUT/1",
        "configuration": configuration_ref,
        "policy": policy_ref,
        "calendar": calendar_ref,
        "sources": source_refs,
        "schedule": schedule_ref,
        "market_days": selected,
    }
    input_digest = hashlib.sha256(
        paper_account_config._canonical(digest_material).encode("utf-8")
    ).hexdigest()
    return {
        "schema": "AQN-DAILY-REPLAY-PREPARATION/1",
        "status": "PREPARATION_ONLY",
        "execution_status": "NOT_EXECUTED",
        "evidence_class": "HISTORICAL_REPLAY_PREPARATION",
        "qualification": "DATA_ONLY_UNQUALIFIED",
        "source_qualified": False,
        "model_called": False,
        "execution_enabled": False,
        "clock_contract": "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1",
        "market_time_domain": "HISTORICAL_MARKET_TIMELINE",
        "wall_time_domain": "REAL_LEDGER_CLOCK",
        "final_acceptance": False,
        "configuration": configuration_ref,
        "policy": policy_ref,
        "calendar": calendar_ref,
        "source_provider_contract_ids": source_refs,
        "schedule": schedule_ref,
        "input_digest": input_digest,
        "slots": slots,
    }
