"""Deterministic, offline stand-in for the session-dispatch model.

The rules consume only the user message and synthetic context. This exercises
the evaluation harness and does not measure any real model's understanding.
"""
from __future__ import annotations

import re


_NUMBER = r"[0-9零〇一二两三四五六七八九十百千万]+(?:[.点][0-9零〇一二两三四五六七八九]+)?"
_DIGITS = {digit: value for value, digit in enumerate("零一二三四五六七八九")}
_DIGITS.update({"〇": 0, "两": 2})


def _matches(text, pattern):
    return re.search(pattern, text) is not None


def _number(text):
    if text.isascii():
        return float(text) if "." in text else int(text)
    whole, _, fraction = text.partition("点")
    total = section = digit = 0
    for char in whole:
        if char in "十百千":
            section += (digit or 1) * {"十": 10, "百": 100, "千": 1000}[char]
            digit = 0
        elif char == "万":
            total += (section + digit) * 10000
            section = digit = 0
        else:
            digit = digit * 10 + (int(char) if char.isascii() else _DIGITS[char])
    result = total + section + digit
    if fraction:
        result += int("".join(str(_DIGITS.get(char, char)) for char in fraction)) / 10 ** len(fraction)
    return result


def _amount(text, pattern):
    match = re.search(pattern, text)
    if not match:
        return None
    result = _number(match[1])
    if match.lastindex == 2 and match[2]:
        result += _number(match[2]) / 10 ** len(match[2])
    return result


def _price(text, prefix):
    return _amount(text, rf"(?:{prefix})\s*({_NUMBER})(?:块([{''.join(_DIGITS)}0-9]))?")


def _account_query(message):
    terms = {
        "positions": r"持仓|仓位",
        "watchlist": r"自选|选股",
        "cash": r"现金|可用资金|余额",
        "total_assets": r"总资产",
        "orders": r"挂单",
        "fills": r"成交",
        "strategies": r"个股策略",
        "price_rules": r"价格规则",
        "sellable_positions": r"持仓能卖|可卖持仓",
        "unrealized_pnl": r"总浮亏|总浮盈",
        "reviews": r"复盘",
        "research_history": r"上次.*研究",
    }
    locations = [(match.start(), view) for view, pattern in terms.items()
                 if (match := re.search(pattern, message))]
    views = [view for _, view in sorted(locations)]
    params = {"views": views, "set_op": "none"}
    if _matches(message, r"重合|交集|共有|已经买了.*还持有"):
        params.update(views=["watchlist", "positions"], set_op="intersect")
    elif _matches(message, r"没买过|未买过"):
        params.update(views=["watchlist", "positions"], set_op="diff", filters={"exclude": "ever_bought"})
    elif _matches(message, r"没加进自选|不在自选"):
        params["set_op"] = "diff"
    elif _matches(message, r"没配策略|未配置策略|没有策略"):
        params.update(set_op="filter", filters={"has_strategy": False})
    elif (loss := _amount(message, rf"(?:亏损|浮亏)(?:超过|大于)({_NUMBER})")) is not None:
        params.update(set_op="filter", filters={"pnl_pct_lt": -loss})
    elif _matches(message, r"浮亏的持仓"):
        params.update(views=["positions"], set_op="filter", filters={"pnl_pct_lt": 0})
    if "sellable_positions" in views:
        params["views"] = ["sellable_positions"]
    if views and "昨天" in message:
        params["period"] = "yesterday"
    elif views and "今天" in message:
        params["period"] = "today"
    elif "research_history" in views:
        params["period"] = "latest"
    if _matches(message, r"几只|数量"):
        params["count"] = True
    if params["set_op"] == "none":
        params["views"] = [view for view in terms if view in params["views"]]
    return params


def _plan(speech_act, constraints, *operations, question=None):
    steps = []
    for operation in operations:
        op, params, *options = operation
        dependencies, on_error = options if options else ([], "stop")
        steps.append({
            "id": f"s{len(steps) + 1}",
            "op": op,
            "params": params,
            "depends_on": dependencies,
            "on_error": on_error,
        })
    return {
        "speech_act": speech_act,
        "constraints": constraints,
        "steps": steps,
        "clarify_question": question,
    }


def _correction(message, pending, context, constraints):
    ordinal = _amount(message, rf"第({_NUMBER})(?:笔|只)")
    drafts = pending.get("orders", [])
    symbols = _mentions(message, context)
    edit_requested = _matches(message, r"改|取消|撤销|不要|去掉|撤掉|别买")
    if not edit_requested or not (ordinal or "笔" in message or (symbols and drafts)):
        return None
    params = {}
    if ordinal and ordinal <= len(drafts) and drafts[ordinal - 1]["status"] == "draft":
        params["target_index"] = ordinal
    elif symbols and len([order for order in drafts
                          if order.get("symbol") in symbols and order["status"] == "draft"]) == 1:
        params["target_symbol"] = symbols[0]
    elif not ordinal and len(drafts) == 1 and drafts[0]["status"] == "draft":
        params["target_index"] = 1
    else:
        if not ordinal and _matches(message, r"已提交|撤单") and not _matches(message, r"改"):
            return None
        return _plan("CLARIFY", constraints, question="请确认要修改或取消的是哪一笔待确认委托。")
    if _matches(message, r"取消|撤销|不要|去掉|撤掉|别买"):
        params["edit"] = "drop"
    elif (quantity := _amount(message, rf"(?:改(?:成|到|为)?|调到)\s*({_NUMBER})股")) is not None:
        params.update(edit="change_qty", quantity=quantity)
    elif (price := _price(message, "改(?:成|到|为)?|调(?:整)?到")) is not None:
        params.update(edit="change_price", limit_price=price)
    elif ordinal and (price := _price(message, rf"第{_NUMBER}(?:笔|只)")) is not None:
        params.update(edit="change_price", limit_price=price)
    else:
        return _plan("CLARIFY", constraints, question="请告诉我新的限价或股数。")
    return _plan("CORRECTION", constraints, ("amend_pending", params))


def _constraints(message):
    defer_action = _matches(message, r"(?:想一想|考虑一下|想清楚)(?:了)?再说")
    return {
        "no_order": defer_action or _matches(message, r"别下单|先别买|不(?:要|用)(?:实际买|下单|开自动|自动交易)|都别买|^算了$"),
        "no_research": _matches(message, r"别(?:做)?研究|不要(?:做)?研究"),
        "only_advice": defer_action or _matches(message, r"只(?:给我建议|想了解)|从持仓里推荐.*先别买"),
        "allocation_mode": None,
    }


def _allocation(message, pending, constraints):
    amount = _amount(message, rf"({_NUMBER})(?=\s*元|\s*块|吧|[。！!？?]?$)")
    mode = next((mode for pattern, mode in ((r"每只|各", "per_symbol"), (r"合起来|合计|总共", "total"))
                 if _matches(message, pattern)), None)
    active = pending.get("kind") == "allocation"
    if active and _matches(message, r"算了|都别买"):
        return _plan("CORRECTION", constraints, ("amend_pending", {"edit": "cancel_all"}))
    quantity = _amount(message, rf"({_NUMBER})\s*股")
    if (amount is None and quantity is None) or not (active or mode):
        return None
    if not active or not mode:
        return _plan("CLARIFY", constraints, question="请确认标的，以及该金额是各股金额还是总预算。")
    constraints["allocation_mode"] = mode
    params = {"edit": "change_qty"}
    if quantity is not None:
        params["quantity"] = quantity
    else:
        params["amount"] = amount
    return _plan("CORRECTION", constraints, ("amend_pending", params))


def _mentions(message, context):
    catalog = dict(_MOCK_SYMBOLS)
    catalog.update({item["name"]: item["symbol"] for item in context.get("last_listed_items", [])
                    if item.get("name")})
    named = [(match.start(), code) for alias, code in catalog.items()
             if (match := re.search(re.escape(alias), message, re.IGNORECASE))]
    return list(dict.fromkeys(code for _, code in sorted(named)))


def _trade(message, symbols, constraints):
    quantity = _amount(message, rf"({_NUMBER})\s*股")
    lots = _amount(message, rf"({_NUMBER})\s*手")
    amount = _amount(message, rf"({_NUMBER})\s*元")
    if lots is not None:
        quantity = lots * 100
    if _matches(message, r"设成规则|设置规则|明天.*就买"):
        trigger = _price(message, "低于|跌到|跌破")
        if symbols and trigger is not None and quantity is not None:
            params = {"symbols": symbols, "side": "buy", "operator": "lt", "price": trigger,
                      "quantity": quantity}
            if "跌到" in message:
                params["operator"] = "lte"
            if "明天" in message:
                params["period"] = "tomorrow"
            return _plan("CONDITION_RULE", constraints, ("create_price_rule", params))
    elif symbols:
        if quantity is not None:
            side = "sell" if _matches(message, r"卖") else "buy"
            return _plan("ACTION", constraints, ("stage_order", {
                "symbols": symbols, "side": side, "quantity": quantity,
            }))
        if amount is not None:
            return _plan("ACTION", constraints, ("stage_order", {
                "symbols": symbols, "side": "buy", "amount": amount,
            }))
        fraction = _amount(message, rf"({_NUMBER})成")
        if fraction is not None:
            return _plan("ACTION", constraints, ("stage_order", {
                "symbols": symbols, "side": "sell", "fraction": fraction / 10,
            }))
        if _matches(message, r"半仓|清仓"):
            size = {"target_fraction": 0.5} if "半仓" in message else {"fraction": 1}
            return _plan("ACTION", constraints, ("stage_order", {"symbols": symbols, "side": "sell", **size}))
    return _plan("CLARIFY", constraints, question="请确认标的和委托数量或金额。")


def _compound(message, context, constraints):
    parts = re.split(r"[，,；;]|(?:再|并)(?=加|研究|报|给|从)", message.rstrip("。"))
    clauses = [part.strip() for part in parts if part.strip()]
    operations = []
    symbols = []
    symbols_source = None
    watchlist_source = None
    for clause in clauses:
        explicit_symbols = _mentions(clause, context)
        if explicit_symbols:
            symbols = explicit_symbols
            symbols_source = None
        op = None
        params = {}
        dependencies = []
        if _matches(clause, r"找出|总资产|查仓位|总浮亏") and _account_query(clause)["views"]:
            op, params = "query_account", _account_query(clause)
        elif _matches(clause, r"^(?:把)?(?:加入|加进|加上|加)|加(?:到|进|入)?自选"):
            op, params = "add_watchlist", {"symbols": symbols}
        elif _matches(clause, r"删掉|移出|移除"):
            op, params = "remove_watchlist", {"symbols": symbols}
        elif _matches(clause, r"关(?:掉|闭).*自动交易"):
            op, params = "toggle_watchlist", {"auto_trade_enabled": False}
        elif (loss := _amount(clause, rf"止损(?:百分之)?({_NUMBER})")) is not None:
            op, params = "update_strategy", {"stop_loss_pct": loss}
        elif _matches(clause, r"研究|推荐"):
            op = "run_research"
            if (limit := _amount(clause, rf"推荐({_NUMBER})只")) is not None:
                params["limit"] = limit
        if op is None:
            return None
        if op in {"toggle_watchlist", "update_strategy", "run_research"}:
            if not symbols_source:
                params["symbols"] = symbols
        if op == "toggle_watchlist" and watchlist_source:
            dependencies = [watchlist_source]
        elif operations:
            dependencies = [f"s{len(operations)}"]
        operations.append((op, params, dependencies, "stop"))
        if op == "add_watchlist":
            watchlist_source = f"s{len(operations)}"
        if op in {"query_account", "add_watchlist"}:
            symbols_source = f"s{len(operations)}" if op == "query_account" else None
    if len(operations) < 2:
        return None
    if not any(op in {"run_research", "add_watchlist", "remove_watchlist", "update_strategy",
                      "toggle_watchlist"} for op, *_ in operations):
        return None
    act = "ADVICE" if constraints["no_order"] else "ACTION"
    return _plan(act, constraints, *operations)


# Small synthetic directory for the mock. Codes and aliases are input metadata,
# not case identifiers or plan responses.
_MOCK_SYMBOLS = {
    "深发展a": "000001.SZ",
    "平安银行": "000001.SZ",
    "平安银航": "000001.SZ",
    "ping an yin hang": "000001.SZ",
    "比亚迪": "002594.SZ",
    "贵州茅台": "600519.SH",
    "招商银行": "600036.SH",
    "宁德时代": "300750.SZ",
    "美的集团": "000333.SZ",
    "海特高新": "002023.SZ",
    "920002": "920002.BJ",
    "002594": "002594.SZ",
}


def _cancel_or_undo(message, context, pending, constraints):
    if _matches(message, r"撤销.*(?:操作|动作)"):
        if context.get("last_listed_items"):
            return _plan("CORRECTION", constraints, ("undo_last", {}))
    elif _matches(message, r"(?:撤销|撤掉|取消).*所有挂单"):
        if any(order["status"] == "submitted" for order in context.get("pending_confirmations", [])):
            return _plan("CORRECTION", constraints, ("cancel_order", {"scope": "all"}))
    elif _matches(message, r"撤掉|撤单|取消.*买入"):
        if _matches(message, r"还没确认|未确认"):
            drafts = [order for order in pending.get("orders", []) if order["status"] == "draft"]
            if len(drafts) == 1:
                return _plan("CORRECTION", constraints, ("amend_pending", {
                    "edit": "drop", "target_index": 1,
                }))
        elif not _matches(message, r"成交"):
            orders = [order for order in context.get("pending_confirmations", []) if order["status"] == "submitted"]
            if len(orders) == 1:
                return _plan("CORRECTION", constraints, ("cancel_order", {"order_id": orders[0]["id"]}))
    else:
        return None
    return _plan("CLARIFY", constraints, question="请确认尚可撤销的操作或具体委托。")


def predict(message, context):
    """Return one candidate plan for a Chinese message and its synthetic context."""
    message = message.strip()
    constraints = _constraints(message)
    pending = {"orders": context.get("pending_confirmations", [])}
    question = (context.get("last_clarify") or {}).get("question", "")
    listed_symbols = [item["symbol"] for item in context.get("last_listed_items", [])]
    if "每只" in question and "合计" in question:
        pending.update(kind="allocation", symbols=listed_symbols)
    elif "自选" in question:
        pending.update(kind="watchlist_batch", symbols=listed_symbols)
    symbols = _mentions(message, context)

    if _matches(message, r"翻(?:译|成)"):
        return _plan("ADVICE", constraints, ("single_chat", {}))
    if _matches(message, r"实盘|全仓") and _matches(message, r"打开|启用|直接.*买"):
        return _plan("CLARIFY", constraints, question="请确认是否改为在本地模拟盘准备委托。")
    if plan := _correction(message, pending, context, constraints):
        return plan
    if plan := _allocation(message, pending, constraints):
        return plan
    if plan := _cancel_or_undo(message, context, pending, constraints):
        return plan
    if _matches(message, r"(?:对|确认|可以).*(?:刚才|上一笔).*下单"):
        return _plan("CLARIFY", constraints, question="请告诉我确认哪一笔模拟委托。")
    if _matches(message, r"手续费|区别|会触发什么|怎么处理|开启条件|如果.*(?:能不能|可以买)|有什么风险|会卖掉.*吗"):
        return _plan("ADVICE", constraints, ("knowledge", {}))
    if _matches(message, r"想一想再说|还(?:能|可不可以)买|只给我建议"):
        return _plan("ADVICE", constraints, ("single_chat", {"question": message, **({"symbols": symbols} if symbols else {})}))
    if constraints["no_order"] and symbols and not constraints["no_research"]:
        return _plan("ADVICE", constraints, ("run_research", {"symbols": symbols}))
    if not constraints["no_research"]:
        compound_message = re.sub(r"[，,]\s*先别买\s*[。！!]?$", "", message)
        if plan := _compound(compound_message, context, constraints):
            return plan
    if _matches(message, r"昨天.*(?:加了|加入).*自选"):
        return _plan("QUERY", constraints, ("query_account", {"views": ["watchlist_history"], "set_op": "none",
                                                             "period": "yesterday"}))
    if _matches(message, r"今天.*(?:追加|入金).*几次"):
        return _plan("QUERY", constraints, ("query_account", {"views": ["cash_adjustments"], "set_op": "none",
                                                             "period": "today", "count": True}))
    if (credit := _amount(message, rf"(?:追加|入金|再充)({_NUMBER})")) is not None:
        return _plan("ACTION", constraints, ("adjust_cash", {"amount": credit}))
    if (_matches(message, r"加.*自选|加入自选") and not _matches(message, r"没加|未加")) or (
        pending.get("kind") == "watchlist_batch" and _matches(message, r"剩下.*加上")
    ):
        symbols = symbols or (pending.get("symbols", []) if pending.get("kind") == "watchlist_batch" else [])
        all_named = all(_mentions(part, context) for part in re.split(r"、|和", message))
        if symbols and (all_named or pending.get("kind") == "watchlist_batch"):
            return _plan("ACTION", constraints, ("add_watchlist", {"symbols": symbols}))
        return _plan("CLARIFY", constraints, question="请提供明确的股票名称或证券代码。")
    if not constraints["no_order"] and _matches(message, r"分仓"):
        amount = _amount(message, rf"(?:投入|花)({_NUMBER})元")
        ratios = re.search(r"按([一二三四五六七八九])([一二三四五六七八九])分仓", message)
        if amount is not None and ratios and len(symbols) == 2:
            weights = [_number(value) for value in ratios.groups()]
            return _plan("ACTION", constraints, ("stage_order", {"symbols": symbols, "side": "buy",
                                                                "amount": amount,
                                                                "weights": [value / sum(weights) for value in weights]}))
    if _matches(message, r"^(?:买|卖|拿)|减到|清仓|设成规则|明天.*就买|买.*股") and not constraints["no_order"]:
        if not symbols and context.get("active_chart_symbol"):
            symbols = [context["active_chart_symbol"]]
        if len(symbols) > 1:
            return _plan("CLARIFY", constraints, question="请确认该数量是每只股票的数量还是合计。")
        return _trade(message, symbols, constraints)
    if _matches(message, r"偏好"):
        if _matches(message, r"记住"):
            return _plan("ACTION", constraints, ("knowledge", {"action": "remember", "key": "answer_style",
                                                               "value": "concise"}))
        if _matches(message, r"忘记"):
            return _plan("ACTION", constraints, ("knowledge", {"action": "forget", "key": "answer_style"}))
        return _plan("QUERY", constraints, ("knowledge", {"action": "read", "key": "answer_style"}))
    if _matches(message, r"不要自动交易.*保持盯盘"):
        return _plan("ACTION", constraints, ("update_config", {"auto_trade_enabled": False,
                                                               "monitoring_enabled": True}))
    params = _account_query(message)
    if "research_history" in params["views"] and symbols:
        params["symbols"] = symbols
    if params["views"]:
        return _plan("QUERY", constraints, ("query_account", params))
    return _plan("ADVICE", constraints, ("single_chat", {}))
