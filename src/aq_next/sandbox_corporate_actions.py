"""Apply an operator-supplied corporate action to the isolated sandbox."""
import re
from decimal import Decimal as D, InvalidOperation, ROUND_HALF_UP

from aq_next.local_sandbox_paper import LocalSandboxError, normalize_ashare_symbol

CENT = D("0.01")


def _rate(payload, key):
    try:
        rate = D(str(payload.get(key, 0)))
    except InvalidOperation:
        rate = D("NaN")
    if not rate.is_finite() or not 0 <= rate <= 100:
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_INVALID", "每股现金和送转比例须为有效非负数。")
    return rate


def apply_action(state, payload):
    identifier = payload.get("action_id")
    if not isinstance(identifier, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,96}", identifier):
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_ID_INVALID")
    symbol = normalize_ashare_symbol(payload.get("symbol"))
    dividend, bonus = (_rate(payload,k) for k in ("cash_per_share","bonus_per_share"))
    terms = {"symbol": symbol, "ex_date": payload.get("ex_date"), "cash_per_share": str(dividend.normalize()),
             "bonus_per_share": str(bonus.normalize())}
    existing = state.get("corporate_actions", {}).get(identifier)
    if existing:
        if any(existing[k] != v for k,v in terms.items()):
            raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_CONFLICT")
        return {**existing, "cached": True}
    if terms["ex_date"] != state["sandbox_day"] or not (dividend or bonus):
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_INVALID", "请在除权交易日填写非零的每股派息或送转比例。")
    pos = state["positions"].get(symbol)
    if not pos:
        raise LocalSandboxError("SANDBOX_POSITION_NOT_FOUND")
    if any(o["symbol"]==symbol and o["state"]=="PENDING" for o in state["orders"]):
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_PENDING_ORDER", "请先处理该标的挂单，再调整持仓。")
    if any(f["symbol"]==symbol and f["sandbox_day"]==terms["ex_date"] for f in state["fills"]):
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_RECORD_DATE_REQUIRED", "已有除权日成交，需要登记日持仓凭证。")
    qty = pos["quantity"]
    added = qty * bonus
    available_bonus = pos["available_quantity"] * bonus
    if added != int(added) or available_bonus != int(available_bonus):
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_FRACTIONAL", "含零碎股，需要登记结算数量。")
    mark = D(pos.get("last_price") or pos["avg_cost"])
    if dividend >= mark:
        raise LocalSandboxError("SANDBOX_CORPORATE_ACTION_PRICE_INVALID")
    credit = (qty * dividend).quantize(CENT, rounding=ROUND_HALF_UP)
    old_basis = D(pos.get("cost_basis") or D(pos["avg_cost"])*qty)
    basis = max(D(0), old_basis-credit)
    quantity = qty + int(added)
    pos.update(quantity=quantity, available_quantity=pos["available_quantity"]+int(available_bonus),
               avg_cost=str((basis/quantity).quantize(D(".0001"), rounding=ROUND_HALF_UP)),
               cost_basis=str(basis), last_price=str((mark-dividend)/(1+bonus)), quote_source="SANDBOX_EX_REFERENCE")
    state["cash"] = str(D(state["cash"])+credit)
    realized = max(D(0), credit-old_basis)
    state["realized_pnl"] = str(D(state["realized_pnl"]) + realized)
    receipt = {**terms, "action_id": identifier, "added_quantity": int(added), "cash_credit": str(credit),
               "realized_pnl": str(realized), "after_fill_count": len(state["fills"])}
    state.setdefault("corporate_actions", {})[identifier] = receipt
    return {**receipt, "cached": False}
