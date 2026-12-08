"""Explicit, bounded opt-in for future watchlist additions."""
import re
import secrets


def update_memberships(store, state, previous, today, now):
    added = sorted(state["watchlist_items"].keys() - previous["watchlist_items"].keys())
    removed = previous["watchlist_items"].keys() - state["watchlist_items"].keys()
    if not added and not removed:
        return
    rules = state["price_rules"]
    for row in rules:
        if row.get("watchlist_scope") and row["symbol"] in removed and row["status"] in {"ACTIVE", "PAUSED"}:
            row.update(status="CANCELLED", updated_at=now)
            store._append_price_rule_log_unlocked(state, row, "CANCELLED", "已移出自选，停止该票的动态规则")
    for group in state["watchlist_rule_groups"].values():
        terms = group["terms"]
        if group["cancelled"] or today > terms["valid_until"]:
            continue
        for symbol in added:
            if symbol in group.get("initial_symbols", ()) or symbol in group["seen"] or len(group["seen"]) >= group["max_members"]:
                continue
            if sum(r["status"] in {"ACTIVE", "PAUSED"} for r in rules) >= 20:
                group["last_skip"] = f"{symbol} 未登记：活动规则已达 20 条。"
                continue
            if len(rules) >= 100:
                rules.remove(next(r for r in rules if r["status"] not in {"ACTIVE", "PAUSED"}))
            rule = {**terms, "symbol": symbol, "rule_id": "PR-" + secrets.token_hex(6).upper(),
                    "watchlist_scope": group["id"], "session_id": group["session_id"],
                    "created_at": now, "updated_at": now, "status": "ACTIVE", "trigger_count": 0,
                    "last_price": None, "last_execution": None, "last_trigger_at": None, "armed": True}
            group["seen"].append(symbol)
            rules.append(rule)
            store._append_price_rule_log_unlocked(state, rule, "CREATED", f"加入自选，按授权 {group['id']} 登记")


_FUTURE = re.compile(r"(?:以后|今后|将来|未来|后续).{0,8}(?:加入|添加|新增|新加|加进).{0,8}自选")
_COPY = re.compile(r"(?:以后|今后|将来|未来|后续)(?:新)?(?:加入|添加|新增|新加|加进)(?:我的?)?自选(?:池|股|列表)?(?:的股票|的标的|的)?(?:也照办|也按(?:规则)?|按(?:规则)?)\s*(PR-[A-F0-9]+)?(?:\s*(?:执行|办理))?[，,、 ]*(?:最多\s*(\d+)\s*只)?[。！! ]*", re.I)


def dynamic_reply(message, payload, context, store):
    previous = (context or {}).get("previous_sandbox_result") or {}
    confirm = re.fullmatch(r"确认动态规则\s+(\w{8})", message.strip())
    cancel = re.fullmatch(r"取消动态规则\s+(WG-[A-F0-9]+)", message.strip(), re.I)
    if cancel:
        return store.set_watchlist_rule_group(cancel.group(1).upper(), cancel=True)
    if confirm:
        card = previous.get("confirmation") or {}
        if (previous.get("kind") != "RULE_CONFIRM" or card.get("scope_token") != confirm.group(1)
                or card.get("account_id") != store.account_id or not payload.get("thread_id")
                or card.get("session_id") != payload["thread_id"]):
            return {"kind": "RULE_STATUS", "summary": "此会话没有这张待确认的动态自选草稿。"}
        return store.set_watchlist_rule_group("WG-" + confirm.group(1), card=card)
    if not _FUTURE.search(message):
        return None
    matched = _COPY.fullmatch(message.strip())
    if not matched:
        return {"kind": "RULE_STATUS", "summary": "请先登记一条包含明确条件的单票规则，买卖规则还需单票总预算。再发送“以后加入自选的也按规则 PR-编号，最多 3 只”。"}
    rule_id = matched.group(1) or ((previous.get("price_rule") or {}).get("rule") or {}).get("rule_id")
    rule = next((r for r in store.status()["price_rules"]["rules"] if r["rule_id"] == (rule_id or "").upper()), None)
    if not rule or rule["status"] != "ACTIVE" or rule.get("watchlist_scope") or not payload.get("thread_id"):
        return {"kind": "RULE_STATUS", "summary": "请指定一条当前账户生效中的单票规则编号，并在同一会话确认动态范围。"}
    if rule["action"] != "ALERT" and not rule.get("total_budget"):
        return {"kind": "RULE_STATUS", "summary": "未来新增的股票需要独立资金上限，请先创建写明单票总预算的规则。"}
    maximum = int(matched.group(2) or 5)
    if not 1 <= maximum <= 20:
        return {"kind": "RULE_STATUS", "summary": "请将未来新增股票的数量上限设为 1 至 20 只。"}
    token = secrets.token_hex(4).upper()
    text = f"确认动态规则 {token}"
    terms = store._price_rule_terms_snapshot(rule)
    budget = f"，单票预算 {rule['total_budget']} 元" if rule.get("total_budget") else ""
    return {"kind": "RULE_CONFIRM", "summary": f"从确认起，将规则 {rule['rule_id']} 的全部条件复制到最多 {maximum} 只新加入的自选股"
            f"{budget}，有效至 {rule['valid_until']}。现有自选维持原设置。移出即停，同票重新添加不会重复分配。回复“{text}”生效。",
            "confirmation": {"scope_token": token, "confirmation_text": text, "source_rule_id": rule["rule_id"],
                             "terms": terms, "max_members": maximum, "account_id": store.account_id,
                             "session_id": payload["thread_id"]}}
