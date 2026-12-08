"""One-use confirmation codes for money-changing Weixin sandbox actions."""
import secrets

HARD_CONFIRM_SECONDS = 90
HARD_ACTIONS = frozenset({"order", "cancel_orders", "proposal", "adjust_cash", "corporate_action",
                          "sandbox_reset", "clear_watchlist", "scheduled_task_confirm"})


def new_code(orders, *, hard=False):
    digits = 4 if hard else 6
    while True:
        code = f"{secrets.randbelow(10 ** digits):0{digits}d}"
        if code not in orders:
            return code


def hard_ticket(now):
    return {"exact_code": True, "expires_at": now + HARD_CONFIRM_SECONDS}


def begin_hard_confirmation(ticket, code, now, save):
    """Persist use before applying a non-idempotent change; never replay it."""
    if "receipt" in ticket:
        return ticket["receipt"]
    if ticket["expires_at"] <= now:
        return f"确认码 {code} 已过期，操作尚未执行。请重新发起操作。"
    if not ticket.get("exact_code"):
        return "旧版确认已失效，操作尚未执行。请重新发起操作。"
    if ticket.get("confirmation_claimed"):
        return "这条确认已受理，结果待核对。请先查账本或操作历史，不要重复提交。"
    ticket["confirmation_claimed"] = True
    save()
    return None
