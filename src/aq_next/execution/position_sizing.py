"""Deterministic long-position sizing for simulated A-share trades."""

from decimal import Decimal, InvalidOperation, localcontext

from aq_next.core import ComputationPolicy, FeeContext, Rounding, Subject, calculate_fee
from aq_next.execution.fee_schedule import (
    SCHEDULE_ID,
    build_fee_profile,
    select_fee_schedule_version,
)
from aq_next.execution.lot_rules import quantity_rule_for


_CENT = Decimal("0.01")
_COMPUTATION = ComputationPolicy(256, 24, 10, 12)


def _decimal(value, field, *, minimum=Decimal(0), allow_minimum=False):
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise ValueError(f"POSITION_SIZING_{field}_INVALID") from None
    if (not number.is_finite() or number < minimum
            or (number == minimum and not allow_minimum)):
        raise ValueError(f"POSITION_SIZING_{field}_INVALID")
    return number


def _price(value, field):
    price = _decimal(value, field)
    if price > Decimal("99999999999999.99") or price % _CENT:
        raise ValueError(f"POSITION_SIZING_{field}_INVALID")
    return price.normalize()


def calculate_risk_position_size(
    *, net_assets, available_cash, symbol, buy_price, stop_loss_price, risk_pct,
    max_position_pct, trade_date, take_profit_price=None, existing_position_value=0,
):
    """Return a Decimal-valued estimate assuming one entry and one exit.

    Percentages use 1 for 1%. The account policy supplies the position limit.
    Risk and reward include fees at the assumed execution prices. The stop
    scenario depends on execution at the stated price.
    """
    with localcontext() as arithmetic:
        arithmetic.prec = 50
        return _calculate(
            net_assets, available_cash, symbol, buy_price, stop_loss_price, risk_pct,
            max_position_pct, trade_date, take_profit_price, existing_position_value,
        )


def calculate_atr_position_size(*, bars, buy_price, multiple=2, period=14, **terms):
    from aq_next.sandbox_analytics import atr_stop_distance
    from decimal import ROUND_FLOOR

    distance = atr_stop_distance(bars, multiple, period)
    if distance is None or distance <= 0:
        raise ValueError("POSITION_SIZING_ATR_UNAVAILABLE")
    stop = (Decimal(str(buy_price)) - distance).quantize(_CENT, rounding=ROUND_FLOOR)
    return calculate_risk_position_size(buy_price=buy_price, stop_loss_price=stop, **terms)


def _calculate(net_assets, available_cash, symbol, buy_price, stop_loss_price, risk_pct,
               max_position_pct, trade_date, take_profit_price, existing_position_value):
    equity = _decimal(net_assets, "NET_ASSETS")
    cash = _decimal(available_cash, "AVAILABLE_CASH", allow_minimum=True)
    existing = _decimal(existing_position_value, "EXISTING_POSITION_VALUE", allow_minimum=True)
    entry = _price(buy_price, "BUY_PRICE")
    stop = _price(stop_loss_price, "STOP_LOSS_PRICE")
    target = _price(take_profit_price, "TAKE_PROFIT_PRICE") if take_profit_price is not None else None
    risk = _decimal(risk_pct, "RISK_PCT")
    position_limit = _decimal(max_position_pct, "MAX_POSITION_PCT")
    if risk > 100 or position_limit > 100:
        raise ValueError("POSITION_SIZING_PCT_OVER_100")
    if stop >= entry:
        raise ValueError("POSITION_SIZING_STOP_NOT_BELOW_BUY")
    if target is not None and target <= entry:
        raise ValueError("POSITION_SIZING_TARGET_NOT_ABOVE_BUY")

    rule = quantity_rule_for(symbol, trade_date)
    schedule = select_fee_schedule_version(trade_date)
    known_at = trade_date + "T00:00:00+08:00"
    profiles = {side: build_fee_profile(side, schedule, known_at) for side in ("BUY", "SELL")}
    subject = Subject(symbol, "CN", "A_SHARE_EQUITY", "CNY", trade_date)
    risk_budget = equity * risk / 100
    position_budget = max(Decimal(0), equity * position_limit / 100 - existing)
    per_share_risk = entry - stop
    raw_risk_quantity = int(risk_budget // per_share_risk)

    def fee(side, quantity, price):
        shares = str(quantity)
        context = FeeContext(
            "sizing-context", "sizing-account", "sizing-proposal", "sizing-subject", subject,
            side, shares, "CNY", "post", "post", known_at, "PAPER_DEFAULT_ONLY", "0.00", shares,
        )
        return calculate_fee(
            profiles[side], context, quantity=shares, price=format(price, "f"),
            parameter_values={}, policy=_COMPUTATION, gross_rounding=Rounding("0.01", "EXACT"),
        ).total

    def buy_cost(quantity):
        return quantity * entry + fee("BUY", quantity, entry)

    def stop_loss(quantity):
        return buy_cost(quantity) - quantity * stop + fee("SELL", quantity, stop)

    def maximum_quantity(predicate):
        lo, hi = 0, (rule.maximum - rule.buy_minimum) // rule.buy_step + 1
        while lo < hi:
            mid = (lo + hi + 1) // 2
            quantity = rule.buy_minimum + (mid - 1) * rule.buy_step
            if predicate(quantity):
                lo = mid
            else:
                hi = mid - 1
        return rule.buy_minimum + (lo - 1) * rule.buy_step if lo else 0

    risk_quantity = maximum_quantity(lambda quantity: stop_loss(quantity) <= risk_budget)
    cash_quantity = maximum_quantity(lambda quantity: buy_cost(quantity) <= cash)
    position_quantity = maximum_quantity(lambda quantity: quantity * entry <= position_budget)
    final_quantity = min(risk_quantity, cash_quantity, position_quantity)
    constraints = []
    if cash_quantity < risk_quantity and cash_quantity == final_quantity:
        constraints.append("CASH_LIMIT")
    if position_quantity < risk_quantity and position_quantity == final_quantity:
        constraints.append("POSITION_LIMIT")
    if final_quantity == 0:
        constraints.append("BELOW_MINIMUM_LOT")

    total = buy_cost(final_quantity) if final_quantity else Decimal(0)
    loss = stop_loss(final_quantity) if final_quantity else Decimal(0)
    reward_risk = None
    if target is not None and final_quantity:
        reward = target * final_quantity - fee("SELL", final_quantity, target) - total
        reward_risk = reward / loss
    return {
        "symbol": symbol,
        "board": rule.board,
        "trade_date": trade_date,
        "buy_minimum": rule.buy_minimum,
        "buy_step": rule.buy_step,
        "buy_price": entry,
        "stop_loss_price": stop,
        "take_profit_price": target,
        "risk_pct": risk,
        "max_position_pct": position_limit,
        "risk_budget": risk_budget,
        "per_share_stop_risk": per_share_risk,
        "raw_risk_quantity": raw_risk_quantity,
        "risk_quantity": risk_quantity,
        "cash_quantity": cash_quantity,
        "position_quantity": position_quantity,
        "final_quantity": final_quantity,
        "estimated_total_cost": total,
        "estimated_stop_loss": loss,
        "estimated_stop_loss_pct": loss * 100 / equity,
        "reward_risk_ratio": reward_risk,
        "constraints": constraints,
        "fee_schedule_id": SCHEDULE_ID,
        "fee_schedule_version": schedule.version,
        "fee_review_after": schedule.review_after,
    }
