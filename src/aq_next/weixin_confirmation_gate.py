"""One-use confirmation codes for money-changing Weixin sandbox actions."""
import hashlib
import hmac
import json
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


def _ticket_digest(ticket, scope):
    # Seal the reviewed command and terms, not its subsequently written receipt.
    keys = ("action", "command", "origin_command", "payload", "order_ids", "proposal_id",
            "symbols", "expires_at", "exact_code")
    material = (scope, {key: ticket[key] for key in keys if key in ticket})
    raw = json.dumps(material, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
                     allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def bind_hard_ticket(ticket, *, scope, origin_command=None):
    if origin_command is not None:
        ticket["origin_command"] = origin_command
    ticket["confirmation_scope"] = _ticket_digest(ticket, scope)
    return ticket


def hard_ticket_is_scoped(ticket, scope):
    stored = ticket.get("confirmation_scope")
    if not scope or not isinstance(stored, str):
        return False
    try:
        return hmac.compare_digest(stored, _ticket_digest(ticket, scope))
    except (ValueError, TypeError):
        return False


def begin_hard_confirmation(ticket, code, now, save, *, scope=None, request_id=None):
    """Persist use before applying a non-idempotent change; never replay it."""
    if scope is not None and not hard_ticket_is_scoped(ticket, scope):
        return "确认码不属于当前账号、绑定或指令，未执行。请重新获取确认码。"
    if ticket.get("invalidated"):
        return "确认码已失效，未执行。"
    if "receipt" in ticket:
        return ticket["receipt"]
    if ticket.get("confirmation_claimed"):
        return "这条确认已受理，结果待核对。请先查账本或操作历史，不要重复提交。"
    if ticket["expires_at"] <= now:
        return f"确认码 {code} 已过期，操作尚未执行。请重新发起操作。"
    if not ticket.get("exact_code"):
        return "旧版确认已失效，操作尚未执行。请重新发起操作。"
    if request_id is not None:
        ticket["confirmation_request_id"] = request_id
    ticket["confirmation_claimed"] = True
    save()
    return None
