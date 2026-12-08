"""One explicitly bound ADD rule per account, instrument and scheduled task."""
from datetime import date
from decimal import Decimal
import re

from aq_next.persistence.ledger import LedgerError, canonical_instrument_identity, instant


def validate_add_rules(rows):
    fields = {"reason", "account_id", "instrument_id", "strategy_id", "task_id", "target_date", "target_weight_bps"}
    seen = set()
    if type(rows) is not list or not 1 <= len(rows) <= 64:
        raise LedgerError("ADD_RULE_INVALID")
    for row in rows:
        if type(row) is not dict:
            raise LedgerError("ADD_RULE_INVALID")
        reason = row.get("reason")
        extra = {"trigger_price"} if reason == "TREND_CONTINUATION" else {"eligible_from"}
        if reason not in ("TREND_CONTINUATION", "PLANNED_TRANCHE") or set(row) != fields | extra:
            raise LedgerError("ADD_RULE_INVALID")
        if any(type(row[k]) is not str or not row[k].strip() or len(row[k]) > 160
               for k in fields - {"target_weight_bps"}):
            raise LedgerError("ADD_RULE_INVALID")
        try:
            symbol = canonical_instrument_identity(row["instrument_id"])
            day = date.fromisoformat(row["target_date"])
            if day.isoformat() != row["target_date"]:
                raise ValueError()
            if reason == "TREND_CONTINUATION":
                price = row["trigger_price"]
                if type(price) is not str or not re.fullmatch(r"[0-9]{1,10}(?:\.[0-9]{1,2})?",price) or Decimal(price) <= 0:
                    raise ValueError()
            else:
                instant(row["eligible_from"])
        except (ValueError, TypeError, LedgerError) as exc:
            raise LedgerError("ADD_RULE_INVALID") from exc
        identity = (row["account_id"],symbol,row["task_id"])
        if identity in seen or type(row["target_weight_bps"]) is not int or not 1 <= row["target_weight_bps"] <= 10000:
            raise LedgerError("ADD_RULE_INVALID")
        seen.add(identity)
    return rows


def evaluate_add(rule, *, mark, cutoff, lots):
    """Use a qualified RAW mark and the original ledger's remaining lot costs."""
    cost = sum(Decimal(lot["cost"]) for lot in lots)
    quantity = sum(lot["quantity"] for lot in lots)
    price = mark["price"]
    if quantity <= 0 or cost <= 0 or quantity * price < cost:
        return "ADD_COST_BASIS_NOT_MET"
    if rule["reason"] == "PLANNED_TRANCHE":
        if cutoff < instant(rule["eligible_from"]):
            return "ADD_TRANCHE_NOT_DUE"
    else:
        trigger = Decimal(rule["trigger_price"])
        if trigger * quantity <= cost or price < trigger:
            return "ADD_TREND_TRIGGER_NOT_MET"
    return None
