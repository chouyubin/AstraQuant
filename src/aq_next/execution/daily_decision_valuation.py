"""D-013 daily reference validation; immutable facts, never a source grant."""
from datetime import datetime, time
import hashlib
import re

from aq_next.execution.daily_open_policy import daily_order_window
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import (
    ClockReading, LedgerError, SHANGHAI, canonical, daily_open_capability, instant, money,
)


DAILY_DECISION_VALUATION_CONTRACT = "AQN-PAPER-DAILY-DECISION-VALUATION/1"
DAILY_DECISION_VALUATION_PURPOSE = "DAILY_DECISION_REFERENCE"


def validate_daily_decision_marks(
    marks, *, account_id, ledger_version, instrument_ids, target_date,
    trading_days, knowledge_cutoff, decision_at, policy, reading,
    replay_clock_contract_id=None,
):
    """Require the latest complete input day at the original research cutoff.

    RAW source authenticity, current configuration/rights and transaction-final
    authority still belong to the original runtime owner. A digest is integrity
    binding, not evidence of those permissions.
    """
    try:
        if type(reading) is not ClockReading or not reading.origin:
            raise ValueError("invalid clock")
        block = daily_open_capability(policy.manifest())
        if block is None or type(marks) is not dict:
            raise ValueError("not daily reference data")
        if (type(instrument_ids) is not tuple or not instrument_ids
                or tuple(sorted(set(instrument_ids))) != instrument_ids
                or any(type(symbol) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", symbol) is None
                       for symbol in instrument_ids)):
            raise ValueError("invalid daily scope")
        start, opening = daily_order_window(
            trading_days=trading_days, knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at, target_date=target_date,
        )
        cutoff, decision = instant(knowledge_cutoff), instant(decision_at)
        input_day = start.astimezone(SHANGHAI).date().isoformat()
        close = datetime.combine(start.date(), time(15, 0), SHANGHAI)
        body = {key: value for key, value in marks.items() if key != "digest"}
        if (marks.get("schema") != "AQN-PAPER-VALUATION-MARKS/1"
                or marks.get("daily_decision_contract_id") != DAILY_DECISION_VALUATION_CONTRACT
                or marks.get("valuation_purpose") != DAILY_DECISION_VALUATION_PURPOSE
                or marks.get("account_id") != account_id or marks.get("ledger_version") != ledger_version
                or marks.get("instrument_ids") != list(instrument_ids)
                or marks.get("target_date") != target_date or marks.get("market_input_day") != input_day
                or marks.get("knowledge_cutoff") != knowledge_cutoff
                or marks.get("decision_at") != decision_at
                or marks.get("clock_origin") != reading.origin
                or instant(marks["clock_lower"]) > reading.lower
                or instant(marks["clock_upper"]) > reading.upper
                or instant(marks["clock_lower"]) > instant(marks["clock_upper"])
                or decision > instant(marks["clock_lower"])
                or instant(marks["valid_until"]) != opening
                or (
                    replay_clock_contract_id is None
                    and (
                        "replay_clock_contract_id" in marks
                        or reading.upper >= opening
                    )
                )
                or (
                    replay_clock_contract_id is not None
                    and (
                        marks.get("replay_clock_contract_id") != replay_clock_contract_id
                        or replay_clock_contract_id != "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1"
                    )
                )
                or marks.get("digest") != hashlib.sha256(canonical(body).encode()).hexdigest()
                or type(marks.get("provider_id")) is not str or not marks["provider_id"]
                or type(marks.get("marks")) is not list):
            raise ValueError("daily reference binding mismatch")
        rows = {}
        for row in marks["marks"]:
            if type(row) is not dict:
                raise ValueError("invalid daily row")
            bar = DailyOpenBar.from_payload(row["daily_bar"])
            symbol = row["instrument_id"]
            if (symbol in rows or symbol not in instrument_ids or bar.instrument_id != symbol
                    or bar.trading_day != input_day or bar.daily_bar_complete is not True
                    or bar.received_at < start or bar.received_at > cutoff
                    or row.get("price_basis") != "RAW" or row.get("bar_interval") != "1d"
                    or row.get("daily_bar_complete") is not True
                    or instant(row["event_time"]) != close
                    or money(row["price"]) != money(bar.close)
                    or row.get("provider_id") != marks["provider_id"]
                    or row.get("provider_contract_id") != bar.provider_contract_id
                    or bar.provider_contract_id not in block["source_provider_contract_ids"]
                    or row.get("raw_row_digest") != bar.source_row_digest
                    or row.get("response_body_sha256") != bar.response_digest
                    or instant(row["received_at"]) != bar.received_at):
                raise ValueError("daily reference row mismatch")
            rows[symbol] = row
        if set(rows) != set(instrument_ids):
            raise ValueError("incomplete daily scope")
        return rows
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, LedgerError) as exc:
        raise LedgerError("DAILY_DECISION_VALUATION_INVALID") from exc


def validate_daily_risk_reference(snapshot, terms, valuation, reading):
    """Bind daily risk facts to the original persisted policy and calendar."""
    import json
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, canonical_instrument_identity
    try:
        if (type(terms) is not dict or terms.get("timing_policy_id") != DAILY_NEXT_OPEN_TIMING
                or type(valuation) is not dict):
            raise ValueError("daily reference required")
        policy = paper_default_policy_from_manifest(json.loads(snapshot["policy_bindings"][terms["policy_id"]]))
        days = tuple(snapshot["calendar_bindings"][terms["calendar_id"]])
        symbols = tuple(valuation["instrument_ids"])
        if canonical_instrument_identity(terms["instrument_id"]) not in symbols:
            raise ValueError("requested instrument missing")
        validate_daily_decision_marks(
            valuation, account_id=snapshot["account_id"], ledger_version=snapshot["version"],
            instrument_ids=symbols, target_date=terms["target_date"], trading_days=days,
            knowledge_cutoff=terms["knowledge_cutoff"], decision_at=terms["decision_at"],
            policy=policy, reading=reading,
        )
        start, opening = daily_order_window(
            trading_days=days, knowledge_cutoff=terms["knowledge_cutoff"],
            decision_at=terms["decision_at"], target_date=terms["target_date"],
        )
        return {"contract_id": DAILY_DECISION_VALUATION_CONTRACT,
                "market_input_day": start.date().isoformat(),
                "execution_at": opening.isoformat(), "knowledge_cutoff": terms["knowledge_cutoff"]}
    except (AttributeError, KeyError, TypeError, ValueError, LedgerError) as exc:
        raise ValueError("DAILY_DECISION_VALUATION_INVALID") from exc
