"""D015 SAFE15 reference projection; integrity facts, never source authority."""
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import re

from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME


CONTRACT_ID = "AQN-PAPER-DAILY-RISK-OBSERVATION/1"
_TZ = timezone(timedelta(hours=8))
_KEYS = {
    "contract_id", "calendar_id", "trading_days", "policy_id", "market_input_day",
    "reference_valid_until", "source_marks", "reference_digest",
}
_MARK_KEYS = {
    "instrument_id", "provider_id", "provider_contract_id", "raw_row_digest",
    "response_body_sha256", "received_at",
}


def _hash(value):
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()


def _instant(value):
    if type(value) is not str:
        raise ValueError("DAILY_REFERENCE_INVALID")
    result = datetime.fromisoformat(value)
    if result.tzinfo is None or result.utcoffset() is None:
        raise ValueError("DAILY_REFERENCE_INVALID")
    return result


def _identity(value):
    # Rechecking the same original bar later is not a new market observation.
    # Receipt/response wrapper times are retained but do not renew this basis.
    return {
        name: value[name] for name in (
            "contract_id", "calendar_id", "trading_days", "policy_id",
            "market_input_day", "reference_valid_until",
        )
    } | {"source_marks": [{key: row[key] for key in (
        "instrument_id", "provider_id", "provider_contract_id", "raw_row_digest",
    )} for row in value["source_marks"]]}


def validate_daily_reference(value, *, required_ids, lower, upper):
    """Validate a cold reference summary, without authenticating its source."""
    try:
        if (type(value) is not dict or set(value) != _KEYS
                or value["contract_id"] != CONTRACT_ID
                or lower.tzinfo is None or upper.tzinfo is None
                or lower.utcoffset() is None or upper.utcoffset() is None or lower > upper
                or lower.astimezone(_TZ).date() != upper.astimezone(_TZ).date()):
            raise ValueError
        for name in ("calendar_id", "policy_id"):
            if type(value[name]) is not str or not value[name] or len(value[name]) > 256:
                raise ValueError
        days = value["trading_days"]
        if (type(days) is not list or not days
                or any(type(day) is not str or date.fromisoformat(day).isoformat() != day for day in days)
                or days != sorted(set(days))):
            raise ValueError
        completed = [day for day in days if datetime.combine(date.fromisoformat(day), DAILY_COMPLETION_TIME, _TZ) <= lower]
        if not completed or completed[-1] != value["market_input_day"]:
            raise ValueError
        index = days.index(completed[-1])
        if index + 1 >= len(days):
            raise ValueError
        complete = datetime.combine(date.fromisoformat(completed[-1]), DAILY_COMPLETION_TIME, _TZ)
        until = datetime.combine(date.fromisoformat(days[index + 1]), DAILY_COMPLETION_TIME, _TZ)
        if _instant(value["reference_valid_until"]) != until or upper >= until:
            raise ValueError
        source_marks = value["source_marks"]
        if type(source_marks) is not list or not source_marks:
            raise ValueError
        ids = []
        for row in source_marks:
            if type(row) is not dict or set(row) != _MARK_KEYS:
                raise ValueError
            symbol = row["instrument_id"]
            if type(symbol) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", symbol) is None:
                raise ValueError
            ids.append(symbol)
            if any(type(row[key]) is not str or not row[key] or len(row[key]) > 256
                   for key in ("provider_id", "provider_contract_id")):
                raise ValueError
            if any(type(row[key]) is not str or re.fullmatch(r"[0-9a-f]{64}", row[key]) is None
                   for key in ("raw_row_digest", "response_body_sha256")):
                raise ValueError
            if not complete <= _instant(row["received_at"]) <= lower:
                raise ValueError
        if ids != sorted(set(ids)) or ids != sorted(required_ids):
            raise ValueError
        if (len({row["provider_id"] for row in source_marks}) != 1
                or len({row["provider_contract_id"] for row in source_marks}) != 1):
            raise ValueError
        if value["reference_digest"] != _hash(_identity(value)):
            raise ValueError
        return datetime.combine(date.fromisoformat(completed[-1]), time(15, 0), _TZ)
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("DAILY_REFERENCE_INVALID") from exc


def daily_reference_from_facts(facts):
    """Project the original qualified RiskOrderContext; this issues no grant."""
    metadata = facts.get("daily_observation")
    if metadata is None:
        return None
    try:
        valuation = facts["valuation"]
        if (type(metadata) is not dict or type(valuation) is not dict
                or metadata["contract_id"] != CONTRACT_ID
                or valuation.get("daily_observation_contract_id") != CONTRACT_ID
                or valuation.get("valuation_purpose") != "DAILY_RISK_OBSERVATION"
                or valuation.get("account_id") != facts["account_id"]
                or valuation.get("ledger_version") != facts["ledger_version"]
                or any(valuation.get(name) != metadata[name] for name in (
                    "calendar_id", "policy_id", "market_input_day", "reference_valid_until"))):
            raise ValueError
        value = {name: metadata[name] for name in (
            "contract_id", "calendar_id", "trading_days", "policy_id", "market_input_day", "reference_valid_until",
        )}
        value["source_marks"] = sorted([
            {key: row[key] for key in _MARK_KEYS} for row in valuation["marks"]
        ], key=lambda row: row["instrument_id"])
        value["reference_digest"] = _hash(_identity(value))
        validate_daily_reference(
            value, required_ids=valuation["instrument_ids"],
            lower=_instant(facts["clock_lower"]), upper=_instant(facts["clock_upper"]),
        )
        return value
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("DAILY_REFERENCE_INVALID") from exc
