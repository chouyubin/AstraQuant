"""Local account views and edits to conversation drafts. No model access."""

import json
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation

from aq_next.ashare_symbol_resolver import AshareSymbolResolver
from aq_next.local_sandbox_paper import _market_now, chat_projection
from aq_next.sandbox_execution_quote import PRACTICE_MODE


ACCOUNT_OVERVIEW = ("positions", "watchlist", "cash", "total_assets", "orders", "strategies", "unrealized_pnl")


PINGAN_VIEWS = (
    "fundflow", "sector", "sector_stocks", "hot", "news", "research", "news_research",
    "etf", "circle", "circle_posts", "circle_holdings", "fund",
)
_PINGAN_GUIDE = "请前往「设置 → 行情来源 → 平安证券 AI Skill」，填写并保存 API Key，再检查已保存配置。"
_TOPIC = r"[\w·.-]{1,32}"
_PINGAN_PATTERNS = (
    ("circle_holdings", rf"股友圈(?P<subject>{_TOPIC}?)圈子?(?:的)?热门持仓"),
    ("circle_posts", rf"股友圈(?P<subject>{_TOPIC}?)圈子?(?:的)?(?:热门帖子|热点内容)"),
    ("circle", rf"股友圈(?P<subject>{_TOPIC}?)圈子?"),
    ("fundflow", rf"(?P<subject>{_TOPIC}?)\s*(?:的)?(?:主力资金(?:流向)?|资金流向)"),
    ("sector_stocks", rf"(?P<subject>{_TOPIC}?)板块(?:的)?(?:领涨股|成分股)(?:有哪些)?"),
    ("sector", rf"(?P<subject>{_TOPIC}?)板块行情"),
    ("hot", r"(?:平安)?(?:热股)?(?P<subject>飙升榜|浏览榜|热搜榜|加自选榜|热股榜|大家都在加什么自选)(?:有哪些)?"),
    ("news_research", rf"(?P<subject>{_TOPIC}?)\s*(?:的)?(?:最新)?(?:平安)?(?:新闻|资讯)(?:和|与|及)研报"),
    ("research", rf"(?P<subject>{_TOPIC}?)\s*(?:的)?(?:最新)?(?:平安)?研报"),
    ("news", rf"(?P<subject>{_TOPIC}?)\s*(?:的)?(?:最新|平安)(?:新闻|资讯)"),
    ("fund", r"(?P<subject>(?:低回撤|收益|热销|人气|定投|高股息)?)公募基金(?:筛选|排行(?:榜)?)?"),
    ("etf", r"(?P<subject>(?:高股息|低估值|红利|沪深300|半导体|低费率|\s)*)ETF(?:筛选)?"),
)


def recognize_pingan_query(message):
    text = re.sub(r"^(?:请|帮我|我想|查询|查一下|看看|查看|筛选|今天|今日|\s)+", "", message.strip())
    text = text.strip(" ？?。！!")
    for view, pattern in _PINGAN_PATTERNS:
        match = re.fullmatch(pattern, text, re.I)
        if match:
            return {"view": view, "subject": match["subject"].strip()}
    return None


def _pingan_rows(value):
    if isinstance(value, list):
        return [row for row in value if isinstance(row, dict)]
    if isinstance(value, dict):
        for key in ("items", "list", "rows", "chunks", "results", "records", "data", "body"):
            if isinstance(value.get(key), (dict, list)):
                return _pingan_rows(value[key])
    return []


def _circle_id(row):
    value = row.get("circleId") or row.get("circle_id")
    content = row.get("content_with_weight") or row.get("content", "")
    if not value:
        match = re.search(r"""(?:circle_?id|圈子(?:编号|ID))["']?\s*[:：=]\s*["']?(\d+)""", str(content), re.I)
        value = match[1] if match else ""
    match = re.fullmatch(r"(\d+)(?:\.0+)?", str(value))
    return int(match[1]) if match else None


def _pingan_row_text(row):
    values = []
    for key, label in (
        ("name", ""), ("sector_name", ""), ("etfName", ""), ("fundName", ""), ("stockName", ""),
        ("title", ""), ("docnm_kwd", ""), ("标题", ""), ("code", ""), ("stockCode", ""), ("fundCode", ""),
        ("main_net_inflow", "主力净流入（元）"), ("change_pct", "涨跌幅（%）"), ("leading_stock_name", "领涨"),
        ("price", "现价"), ("holdNum", "持仓人数"), ("yielD", "股息率（%）"), ("avgreturn", "收益率（%）"),
        ("content_with_weight", ""), ("content", ""), ("描述", ""), ("日期", ""),
    ):
        value = row.get(key)
        if isinstance(value, (str, int, float)) and str(value).strip():
            if key == "content" and isinstance(value, str) and value.startswith("{"):
                try:
                    article = json.loads(value)
                except ValueError:
                    article = None
                if isinstance(article, dict) and article.get("标题"):
                    value = " ".join(str(article[k]) for k in ("标题", "日期", "描述") if article.get(k))
            values.append((label + " " if label else "") + str(value)[:180])
    return " · ".join(values) or "此条记录缺少可展示的摘要字段"


def _pingan_sections(client, view, subject, resolver):
    if view == "fundflow":
        found = resolver.resolve_query(subject).get("match")
        if not found:
            raise ValueError("请给出主力资金查询标的的准确简称或代码。")
        yield "主力资金", client.query_fundflow([found["symbol"]])
    elif view in {"sector", "sector_stocks"}:
        if view == "sector":
            yield "板块行情", client.query_sector(subject)
        else:
            yield "板块领涨股", client.query_sector_stocks(subject)
    elif view == "hot":
        module = {"飙升榜": "hot_surge", "浏览榜": "hot_watch", "加自选榜": "hot_select",
                  "大家都在加什么自选": "hot_select"}.get(subject, "hot_stock")
        yield subject or "热股榜", client.query_hot_stocks(module_code=module)
    elif view in {"news", "research", "news_research"}:
        if view != "research":
            yield "资讯", client.search_news(subject, top_k=3)
        if view != "news":
            yield "研报", client.search_research_reports(subject, top_k=3)
    elif view == "etf":
        conditions = []
        for cue, field, operator, value in (("高股息", "yielD", 3, "3"), ("低估值", "peFenWei", 4, "0.3"),
                                           ("红利", "indexName", 7, "红利"), ("半导体", "indexName", 7, "半导体"),
                                           ("沪深300", "indexName", 7, "沪深300")):
            if cue in subject:
                conditions.append({"field": field, "type": operator, "value": value})
        yield (subject or "场内") + " ETF", client.filter_etfs(
            wheres=conditions, fields="code,etfName,peFenWei,yielD,cost", orderBy="cost" if "低费率" in subject else "scope",
            orderType="A" if "低费率" in subject else "D")
    elif view == "fund":
        types = {"热销": "hot", "人气": "popularity", "定投": "dingtou"}
        if subject in types:
            filters = {"command": "special", "type": types[subject]}
        else:
            filters = {"field": "maxWithdraw" if "回撤" in subject else "avgreturn"}
            if "高股息" in subject:
                filters["fundKyp"] = "FT525"
        yield (subject or "收益") + "公募基金榜", client.filter_mutual_funds(**filters)
    else:
        if view == "circle_holdings" and subject.isdecimal():
            circle_id = int(subject)
        else:
            action = "hot_posts" if view == "circle_posts" else "search_circle"
            circles = client.query_guyouquan(action, question=subject, top_k=3)
            if view != "circle_holdings":
                yield "股友圈", circles
                return
            ids = {_circle_id(row) for row in _pingan_rows(circles)}
            if len(ids) != 1 or None in ids:
                yield "请用圈子编号指定要查询的热门持仓。匹配的圈子", circles
                return
            circle_id = ids.pop()
        yield "股友圈热门持仓", client.query_guyouquan("hot_holdings", circle_id=circle_id)


def pingan_research_query(params, runtime, resolver):
    from aq_next.data.pingan_skill_client import PingAnSkillClient, PingAnSkillError
    from aq_next.data.source_settings import DataSourceSettings
    from aq_next.persistence.profile_lease import ProfileLeaseError
    from aq_next.providers.secret_store import SecretStorageError

    reply = {"kind": "STATUS", "read_only": True, "authority": "RESEARCH_INPUT_ONLY", "execution_evidence": False}
    subject = params.get("subject", "")
    if re.search(r"账号|账户|密码|密钥|余额|持仓成本|\d{11,}|不要|别查询|禁止", subject):
        return {**reply, "summary": "请只填写需要查询的证券、行业、榜单或圈子名称。"}
    sections = []
    try:
        settings = (DataSourceSettings(runtime["profile_root"], profile_lease=runtime["profile_lease"])
                    if runtime.get("profile_lease") else None)
        client = PingAnSkillClient(source_settings=settings)
        if not client.configured:
            return {**reply, "summary": _PINGAN_GUIDE, "error_code": "MISSING_API_KEY"}
        if not runtime["allow_network_quotes"]:
            return {**reply, "summary": "本次查询已关闭联网。请开启联网读取后重试。", "error_code": "NETWORK_DISABLED"}
        for title, data in _pingan_sections(client, params["view"], subject, resolver):
            rows = _pingan_rows(data)
            lines = [_pingan_row_text(row) for row in rows[:10]]
            sections.append("【" + title + "】\n" + ("\n".join(lines) if lines else "本次没有匹配记录。"))
    except PingAnSkillError as exc:
        sections.append(_PINGAN_GUIDE if exc.code == "MISSING_API_KEY" else str(exc))
        return {**reply, "summary": "\n".join(sections), "error_code": exc.code}
    except (ProfileLeaseError, SecretStorageError):
        return {**reply, "summary": "本机暂时无法读取行情来源凭据。请在设置中检查已保存配置。", "error_code": "CREDENTIAL_UNAVAILABLE"}
    except ValueError as exc:
        return {**reply, "summary": str(exc), "error_code": "INVALID_QUERY"}
    return {**reply, "summary": "平安证券 · 投研数据\n" + "\n".join(sections)}


def sandbox_label(value):
    if isinstance(value, bool):
        return "已开启" if value else "已关闭"
    return {"ACTIVE": "运行中", "PAUSED": "已暂停", "DISABLED": "未开启", "SEMI_AUTO": "半自动确认",
            "FULL_AUTO": "全自动", "BUY": "买入", "SELL": "卖出", "FILLED": "已成交",
            "PENDING": "挂单中", "CANCELLED": "已撤单", "EXPIRED": "已到期", "REJECTED": "已拒绝",
            "COMPLETED": "已完成", "TRIGGERED": "已触发", "FAILED": "失败", "DRAFT": "草稿"}.get(value, value)


def order_status_text(order, status):
    if status == "PENDING":
        label = {
            "MARKET_CLOSED": "休市预约已受理",
            "QUOTE_UNAVAILABLE": "已挂单，等待合格盘中行情",
            "LIMIT_NOT_REACHED": "已挂单，等待触及限价",
            "INSUFFICIENT_QUOTE_LIQUIDITY": "已挂单，等待可撮合数量",
            "WAITING_NEXT_OBSERVATION": "已挂单，等待下一笔合格盘中行情",
            "INSUFFICIENT_CASH_FOR_FEES": "已挂单，可用资金暂不足以支付本次撮合费用",
        }.get(order.get("pending_reason"), "等待盘中行情撮合")
    else:
        label = sandbox_label(status) or "状态未知"
    if status in {"PENDING", "CANCELLED", "EXPIRED"} and order.get("filled_quantity"):
        label = f"已成交 {order['filled_quantity']} 股，余 {order['remaining_quantity']} 股 · {label}"
    if status in {"PENDING", "EXPIRED"} and order.get("target_trade_date"):
        label += f" · 目标交易日 {order['target_trade_date']}"
    return label


def _position_weight(snapshot):
    equity = Decimal(snapshot["total_equity"])
    if equity <= 0:
        return "仓位占比不可计算（净资产非正）"
    return f"仓位占比 {Decimal(snapshot['market_value']) * 100 / equity:.2f}%"


def _account_report(snapshot, team, pending, symbol_label, selected):
    ap = team["autopilot"]
    lines = ["【资金与仓位】",
             f"沙盒{sandbox_label(snapshot['status'])} · 净资产 ¥{snapshot['total_equity']} · {_position_weight(snapshot)}",
             f"可用资金 ¥{snapshot['available_cash']} · 挂单冻结 ¥{snapshot['reserved_cash']} · 持仓市值 ¥{snapshot['market_value']}",
             f"累计盈亏 ¥{snapshot['cumulative_pnl']} · 已实现盈亏 ¥{snapshot['realized_pnl']}",
             "【持仓与 T+1 明细】"]
    positions = [p for p in snapshot["positions"] if not selected or p["symbol"] in selected]
    for p in positions:
        frozen = f" / 委托冻结 {p['reserved_quantity']} 股" if p["reserved_quantity"] else ""
        lines.append(f"{symbol_label(p['symbol'])} · 总持 {p['quantity']} 股（今日可卖 {p['available_quantity']} 股"
                     f" / T+1 锁定 {p['t1_locked_quantity']} 股{frozen}）\n"
                     f"成本 ¥{p['avg_cost']} / 现价 ¥{p['last_price']}（账本估值） · 浮动盈亏 ¥{p['unrealized_pnl']}（{p['unrealized_pnl_pct']}%）")
    if not positions:
        lines.append("所选标的无持仓" if selected else "持仓：空")
    lines.append("【挂单队列】")
    for row in pending:
        lines.append(f"{row['order_id']} · {symbol_label(row['symbol'])} · {sandbox_label(row['side'])} {row['quantity']} 股"
                     f" · 限价 ¥{row['limit_price']} · {order_status_text(row, row['state'])}")
    if not pending:
        lines.append("当前无挂单")
    watched = [symbol_label(r["symbol"]) for r in team["watchlist_items"] if not selected or r["symbol"] in selected]
    strategies = [f"{symbol_label(s)} {sandbox_label(card['status'])}" for s, card in team["symbol_strategies"].items()
                  if not selected or s in selected]
    mode = "公开五档演练（PUBLIC_L1_PRACTICE）" if team["execution_quote_mode"] == PRACTICE_MODE else "仅授权盘口"
    if not ap["calendar_covered"]:
        session = "交易日历尚未覆盖当前日期，预约日待核对"
    elif ap["in_trading_session"]:
        session = "交易时段，模拟委托按合格盘口撮合"
    else:
        session = "当前休市，模拟委托可预约至下一交易时段"
    lines.extend(["【自选与策略】", f"自选 {len(watched)} 只：" + ("、".join(watched) or "空"),
                  f"策略卡 {len(strategies)} 张：" + ("、".join(strategies) or "空"),
                  "【运行与盘口】", f"自动盯盘{sandbox_label(ap['enabled'])} · "
                  + (sandbox_label(ap["execution_mode"]) if ap["enabled"] else "手动"),
                  f"盘口模式：{mode} · {session}"])
    latest = max(team["last_execution_channels"].items(), key=lambda item: item[1]["as_of"], default=None)
    if latest:
        symbol, observation = latest
        channel = observation["channel"] if observation["channel"] != "NONE" else "无合格盘口"
        lines.append(f"最近观察：{symbol_label(symbol)} · {channel} · {observation['as_of']}")
    return "\n".join(lines)


def _period_matches(stamp, period, today):
    if period in (None, "all", "latest"):
        return True
    if not stamp:
        return False
    try:
        day = date.fromisoformat(stamp[:10])
    except (ValueError, TypeError):
        return False
    if period in ("today", "yesterday"):
        return day == today - timedelta(days=int(period == "yesterday"))
    start = today - timedelta(days=today.weekday() + (7 if period == "last_week" else 0))
    return start <= day < start + timedelta(days=7)


@chat_projection()
def query_account(params, sandbox_store, team_store):
    """Evaluate ordered set expressions against the current sandbox account."""
    views = params["views"]
    op = params["set_op"]
    filters = params.get("filters", {})
    selected = params.get("symbols")
    full_report = op == "none" and len(views) > 1 and not params.get("count") and not filters
    # Snapshot rows are capped for the desktop table. Older open tickets still freeze funds.
    with sandbox_store._lock:
        snapshot = sandbox_store.status()
        pending = [row for row in snapshot["orders"] if row["state"] == "PENDING"]
        if (full_report or "orders" in views) and len(pending) != snapshot["pending_order_count"]:
            pending = sandbox_store.pending_orders()
    team = team_store.status()
    positions = {p["symbol"]: p for p in snapshot["positions"]}
    watched = {p["symbol"]: p for p in team["watchlist_items"]}
    directory = AshareSymbolResolver(sandbox_store.profile_root, allow_network=False)
    strategies = team["symbol_strategies"]
    sellable = [s for s, p in positions.items() if p["available_quantity"] > 0]
    pools = {"positions": positions, "watchlist": watched, "strategies": strategies,
             "sellable_positions": sellable, "unrealized_pnl": positions}
    labels = {"positions": "持仓", "watchlist": "自选", "strategies": "策略",
              "sellable_positions": "今日可卖持仓（T+1）", "unrealized_pnl": "持仓浮动盈亏"}

    def values(view):
        items = list(pools[view])
        if op in ("diff", "intersect"):
            right = pools[views[1]]
            items = [symbol for symbol in items if (symbol in right) == (op == "intersect")]
        if selected:
            items = [s for s in items if s in selected]
        if "has_strategy" in filters:
            items = [s for s in items if (s in strategies) == filters["has_strategy"]]
        if filters.get("exclude") == "ever_bought":
            bought = {p["symbol"] for p in sandbox_store.fills_since(None) if p["side"] == "BUY"}
            items = [s for s in items if s not in bought]
        for field in ("pnl_pct_lt", "pnl_pct_gt"):
            if field in filters:
                bound = Decimal(str(filters[field]))
                items = [s for s in items if s in positions and (
                    Decimal(positions[s]["unrealized_pnl_pct"]) < bound if field.endswith("lt")
                    else Decimal(positions[s]["unrealized_pnl_pct"]) > bound)]
        return items

    def symbol_label(symbol):
        name = watched.get(symbol, {}).get("name")
        if not name or name == symbol:
            name = directory.lookup_name(symbol)
        return f"{name}（{symbol}）" if name and name != symbol else symbol

    def item_label(symbol, view):
        label = symbol_label(symbol)
        if view == "positions":
            return f"{label} {positions[symbol]['quantity']} 股"
        if view == "sellable_positions":
            return f"{label} 可卖 {positions[symbol]['available_quantity']} 股"
        if view == "strategies":
            return f"{label} {sandbox_label(strategies[symbol].get('status', ''))}".strip()
        return label

    references = {}
    lines = []
    results = {}
    today = _market_now().date()
    additional_views = []
    for view in views:
        if view in pools:
            items = values(view)
            title = labels[view]
            if op in ("diff", "intersect"):
                title = ("交集" if op == "intersect" else "差集") + f"（{labels[views[0]]}、{labels[views[1]]}）"
            for s in items:
                references[s] = {"symbol": s, "name": watched.get(s, {}).get("name") or s}
            results[view] = items
            if view == "unrealized_pnl":
                pnl = sum((Decimal(positions[s]["unrealized_pnl"]) for s in items), Decimal(0))
                lines.append(f"{title}合计 ¥{pnl:.2f}")
            else:
                detail = "、".join(item_label(s, view) for s in items)
                lines.append(f"{title} {len(items)} 只" if params.get("count") else f"{title}：{detail or '空'}")
            if op in ("diff", "intersect"):
                break
            if view == "positions" and op == "none":
                lines.append(_position_weight(snapshot))
        elif view in ("cash", "total_assets"):
            key, label = ("available_cash", "可用资金") if view == "cash" else ("total_equity", "净资产")
            results[view] = snapshot[key]
            lines.append(f"{label} ¥{snapshot[key]}")
        else:
            if view == "fills":
                rows, title = sandbox_store.fills_since(None), "成交"
            elif view == "orders":
                rows, title = pending, "挂单"
            elif view == "price_rules":
                rows, title = team["price_rules"]["rules"], "价格规则"
            elif view == "reviews":
                rows, title = team["eod_reviews"], "留存盘后复盘"
            elif view == "research_history":
                rows, title = team["recent_runs"], "留存研究"
            elif view == "watchlist_history":
                rows = [r for r in team["action_receipts"] if "WATCHLIST" in r["kind"]]
                title = "留存自选回执"
            elif view == "cash_adjustments":
                rows = [r for r in snapshot["events"] if r["kind"] == "CASH_ADJUSTED"]
                title = "近期留存资金调整"
            else:
                raise ValueError(f"未知账户视图 {view}")
            period = params.get("period")
            rows = [r for r in rows if (not selected or r.get("symbol") in selected or
                    set(r.get("symbols", ())).intersection(selected)) and
                    _period_matches(r.get("filled_at") or r.get("created_at") or r.get("day") or r.get("at"), period, today)]
            if period == "latest":
                rows = rows[-1:]
            results[view] = rows
            def describe(row):
                decision = row.get("decision") or {}
                description = row.get("summary") or decision.get("summary") or decision.get("rationale")
                if description:
                    return str(description)
                return " ".join(str(sandbox_label(row[k])) for k in ("symbol", "side", "quantity", "limit_price", "fill_price",
                                                       "state", "status", "rule_id") if k in row)
            lines.append(f"{title} {len(rows)} 条" + ("。" if params.get("count") or not rows else
                         "。最近记录：" + "；".join(describe(row) for row in rows[-10:])))
            if view not in ACCOUNT_OVERVIEW:
                additional_views.append(lines[-1])
    if full_report:
        displayed = results["orders"] if "orders" in results else [r for r in pending if not selected or r["symbol"] in selected]
        summary = "\n".join([_account_report(snapshot, team, displayed, symbol_label, selected), *additional_views])
    else:
        summary = "。".join(line.rstrip("。") for line in lines) + "。"
    return {"kind": "STATUS", "summary": summary,
            "account_views": results, "watchlist_reference": list(references.values()),
            "sandbox": snapshot, "multi_agent": team}


@chat_projection()
def amend_pending(params, context, sandbox_store, *, allocation_mode=None):
    """Produce a replacement for the trusted thread's draft queue, without submitting it."""
    queue = [dict(row) for row in context.get("pending_confirmations", [])]
    edit = params["edit"]
    if "target_index" in params:
        index = params["target_index"] - 1
        targets = queue[index:index + 1] if index >= 0 else []
    elif "target_symbol" in params:
        targets = [row for row in queue if row["symbol"] == params["target_symbol"]]
        if len(targets) != 1:
            targets = []
    elif edit == "cancel_all" or allocation_mode in ("per_symbol", "total"):
        targets = [row for row in queue if row["status"].lower() in ("draft", "awaiting_confirmation", "not_started")]
    else:
        targets = queue if len(queue) == 1 else []
    if not targets:
        return {"kind": "STATUS", "summary": "当前会话没有唯一匹配的待确认项。你要修改哪只股票？"}
    for row in targets:
        order_id = row.get("order_id")
        if order_id or row["status"].lower() not in ("draft", "not_started", "awaiting_confirmation"):
            receipt = sandbox_store.order_receipt(order_id) if order_id else None
            if not receipt:
                return {"kind": "STATUS", "summary": "此项已离开待确认队列，请在账本核对委托回执。"}
            order = receipt["order"]
            if order["state"] == "PENDING":
                return {"kind": "ACTION_CONFIRM", "action": "cancel_orders", "orders": [order],
                        "summary": f"{row['symbol']} 的委托已提交，是否确认撤销剩余挂单？"}
            return {"kind": "STATUS", "summary": f"{row['symbol']} 委托状态 {sandbox_label(order['state'])}。"
                    + ("已成交，无法修改原委托。" if order["state"] == "FILLED" else "请在账本查看回执。")}
    if edit in ("drop", "cancel_all"):
        queue = [row for row in queue if row not in targets]
    else:
        for index, row in enumerate(targets):
            if edit == "change_price":
                row["limit_price"] = str(params["limit_price"])
                continue
            if "amount" in params:
                amount = Decimal(str(params["amount"]))
                if allocation_mode == "total":
                    amount /= len(targets)
                price = Decimal(str(row.get("limit_price") or 0))
                if not price:
                    return {"kind": "STATUS", "summary": "按金额修改需要先有每股限价。请指定限价。"}
                from aq_next.local_sandbox_paper import estimate_ashare_fees
                qty = int(amount / (price * 100)) * 100
                if qty and price * qty + estimate_ashare_fees(row["side"].upper(), price * qty)["total"] > amount:
                    qty -= 100
            else:
                qty = params["quantity"]
                if allocation_mode == "total":
                    if qty % 100:
                        return {"kind": "STATUS", "summary": "合计股数须能按整手分配，请重新指定。"}
                    lots, extra = divmod(qty // 100, len(targets))
                    qty = 100 * (lots + int(index < extra))
            if qty <= 0 or (row["side"].upper() == "BUY" and qty % 100):
                return {"kind": "STATUS", "summary": "数量不足一手或无法按整手分配，请调整股数或金额。"}
            row["quantity"] = qty
    labels = "、".join(f"{r['symbol']} {r.get('quantity', '待定')} 股" for r in queue)
    return {"kind": "STATUS", "summary": "待确认列表已更新：" + (labels or "空") + "。",
            "pending_confirmations": queue, "last_clarify": None}


@chat_projection()
def _brief_account(sandbox_store, moment):
    with sandbox_store._lock:
        state = sandbox_store._load_unlocked()
        sandbox_store._refresh_unlocked(state, moment)
        snapshot = sandbox_store._project(state, now_dt=moment)
    return snapshot, (state or {}).get("orders", []), (state or {}).get("fills", [])


def _brief_team(team_store):
    # Team status also settles pending price-rule history. Read the validated
    # config directly so asking for a sizing or brief cannot persist it.
    with team_store._lock:
        return team_store._load_unlocked()


def size_risk_position(params, sandbox_store, team_store, *, now_dt=None):
    """Size a hypothetical entry from the current local sandbox account."""
    from aq_next.execution.fee_schedule import FeeScheduleNotCertified
    from aq_next.execution.position_sizing import calculate_risk_position_size
    from aq_next.local_sandbox_paper import LocalSandboxError, normalize_ashare_symbol

    moment = _market_now(now_dt)
    reply = {"kind": "STATUS", "read_only": True}
    labels = {
        "symbol": "股票代码",
        "buy_price": "计划买入价",
        "stop_loss_price": "计划止损价",
        "risk_pct": "最大亏损占净资产百分比",
    }
    missing = [label for field, label in labels.items() if params.get(field) in (None, "")]
    if missing:
        return {**reply, "error_code": "POSITION_SIZING_INPUT_MISSING",
                "summary": "请补充" + "、".join(missing) + "。"}
    try:
        snapshot, orders, _ = _brief_account(sandbox_store, moment)
        if not snapshot["version"]:
            raise ValueError("POSITION_SIZING_ACCOUNT_NOT_INITIALIZED")
        symbol = normalize_ashare_symbol(params.get("symbol"))
        autopilot = _brief_team(team_store)["autopilot"]
        policy_limit = Decimal(str(autopilot["max_position_pct"]))
        requested_limit = params.get("max_position_pct")
        if requested_limit is None:
            limit = policy_limit
        else:
            limit = Decimal(str(requested_limit))
            if not limit.is_finite() or not 0 < limit <= 100:
                raise ValueError("POSITION_SIZING_MAX_POSITION_PCT_INVALID")
            limit = min(policy_limit, limit)
        held = next((p for p in snapshot["positions"] if p["symbol"] == symbol), None)
        held_value = Decimal(held["market_value"]) if held else Decimal(0)
        open_buys = sum((
            Decimal(row["limit_price"]) * (row["quantity"] - row["filled_quantity"])
            for row in orders
            if row["state"] == "PENDING" and row["side"] == "BUY" and row["symbol"] == symbol
        ), Decimal(0))
        result = calculate_risk_position_size(
            net_assets=snapshot["total_equity"], available_cash=snapshot["available_cash"],
            symbol=symbol, buy_price=params.get("buy_price"), stop_loss_price=params.get("stop_loss_price"),
            risk_pct=params.get("risk_pct"), max_position_pct=limit,
            trade_date=moment.date().isoformat(), take_profit_price=params.get("take_profit_price"),
            existing_position_value=held_value + open_buys,
        )
    except (ValueError, InvalidOperation, LocalSandboxError, FeeScheduleNotCertified) as exc:
        code = getattr(exc, "code", str(exc))
        guidance = {
            "POSITION_SIZING_STOP_NOT_BELOW_BUY": "请将计划止损价设为低于计划买入价。",
            "POSITION_SIZING_TARGET_NOT_ABOVE_BUY": "请将计划止盈价设为高于计划买入价。",
            "POSITION_SIZING_RISK_PCT_INVALID": "请填写大于 0 的最大亏损占净资产百分比。",
            "POSITION_SIZING_BUY_PRICE_INVALID": "请填写能按 0.01 元报价的正数买入价。",
            "POSITION_SIZING_STOP_LOSS_PRICE_INVALID": "请填写能按 0.01 元报价的正数止损价。",
            "POSITION_SIZING_ACCOUNT_NOT_INITIALIZED": "请先启用本地沙盒账户。",
        }.get(code, "")
        detail = str(exc)
        if not guidance and detail != code:
            guidance = detail
        return {**reply, "error_code": code, "error_detail": detail,
                "summary": f"仓位测算未完成（{code}）。{guidance}"}

    labels = {"CASH_LIMIT": "可用资金受限", "POSITION_LIMIT": "单票仓位受限", "BELOW_MINIMUM_LOT": "不足最低申报股数"}
    summary = (
        f"【{symbol} 以损定仓】风险预算 ¥{result['risk_budget']:.2f}，"
        f"每股价差风险 ¥{result['per_share_stop_risk']:.2f}，含双边费用按风险可买 {result['risk_quantity']} 股。\n"
        f"建议 {result['final_quantity']} 股，预计买入含费 ¥{result['estimated_total_cost']:.2f}，"
        f"按计划止损价成交预计亏损 ¥{result['estimated_stop_loss']:.2f}"
        f"（净资产 {result['estimated_stop_loss_pct']:.2f}%）。"
    )
    if result["reward_risk_ratio"] is not None:
        summary += f" 含费盈亏比 {result['reward_risk_ratio']:.2f}。"
    if result["constraints"]:
        summary += " " + "、".join(labels[code] for code in result["constraints"]) + "。"
    summary += f"\n费用采用模拟费表 {result['fee_schedule_version']}，止损测算以指定价格成交为前提。"
    return {
        **reply, "summary": summary,
        "position_sizing": {key: format(value, "f") if isinstance(value, Decimal) else value
                            for key, value in result.items()},
    }


@chat_projection()
def pre_market_brief(sandbox_store, team_store, *, now_dt=None):
    """Summarize current sandbox readiness without settling the stored ledger."""
    from aq_next.sandbox_calendar import trading_day
    from aq_next.sandbox_execution_quote import exchange_session_open
    from aq_next.sandbox_multi_agent import _active_strategy, _decimal_or_none, _trailing_percent

    moment = _market_now(now_dt)
    snapshot, orders, _ = _brief_account(sandbox_store, moment)
    team = _brief_team(team_store)
    ap = team["autopilot"]
    open_day = trading_day(moment.date(), sandbox_store.profile_root)
    in_session = exchange_session_open(moment, sandbox_store.profile_root)
    date_label = "日历未覆盖" if open_day is None else ("交易日" if open_day else "休市日")
    highs = team_store.trailing_highs(sandbox_store)
    unmonitored = {symbol for symbol, item in team["watchlist_items"].items()
                   if not item["monitor_enabled"]}
    positions = []
    for position in snapshot["positions"]:
        symbol = position["symbol"]
        raw_card = team["symbol_strategies"].get(symbol)
        card = _active_strategy(team, symbol)
        direct_exit = ap["direct_stop_take_exit"] and symbol not in unmonitored and (raw_card is None or bool(card))
        cost = _decimal_or_none(position["avg_cost"])
        thresholds = {}
        for kind, direction in (("stop_loss", -1), ("take_profit", 1)):
            price = _decimal_or_none(card.get(kind + "_price")) if direct_exit else None
            if direct_exit and price is None and cost is not None:
                pct = _decimal_or_none(card.get(kind + "_pct")) or Decimal(str(ap[kind + "_pct"]))
                price = cost * (1 + direction * pct / 100)
            thresholds[kind + "_price"] = format(price, "f") if price is not None else None
        trailing_pct = _trailing_percent(card, ap, "trailing_stop_pct") if direct_exit else None
        high = _decimal_or_none(highs.get(symbol)) if trailing_pct is not None else None
        activation_pct = _trailing_percent(card, ap, "trailing_activation_pct") if trailing_pct is not None else None
        trailing_watermark = None
        if high is not None and cost is not None and high > cost and trailing_pct is not None:
            if (high - cost) * 100 >= cost * (activation_pct or Decimal(0)):
                trailing_watermark = format(high * (1 - trailing_pct / 100), "f")
        positions.append({
            **position, **thresholds, "strategy_status": (raw_card or {}).get("status"),
            "direct_exit_enabled": direct_exit,
            "highest_observed_price": format(high, "f") if high is not None else None,
            "trailing_stop_pct": format(trailing_pct, "f") if trailing_pct is not None else None,
            "trailing_activation_pct": format(activation_pct, "f") if activation_pct is not None else None,
            "trailing_stop_price": trailing_watermark,
        })

    pending = [row for row in orders if row["state"] == "PENDING"]
    reservations = [row for row in pending if row.get("pending_reason") == "MARKET_CLOSED"]
    guards = {key: ap.get(key) for key in (
        "max_single_order_amount", "max_position_pct", "stop_loss_pct", "take_profit_pct",
        "trailing_stop_pct", "trailing_activation_pct",
    )}
    quote_mode = team["execution_quote_mode"]
    lines = [
        f"【盘前自检】{moment.date()} · {date_label} · {snapshot['calendar_source']}",
        f"账户{sandbox_label(snapshot['status'])} · 盘口模式 {quote_mode} · 自动盯盘{sandbox_label(ap['enabled'])}",
        f"待成交 {len(pending)} 笔（休市预约 {len(reservations)} 笔），冻结资金 ¥{snapshot['reserved_cash']}。",
        f"单笔上限 ¥{guards['max_single_order_amount']}，单票仓位上限 {guards['max_position_pct']}%，"
        f"默认止损 {guards['stop_loss_pct']}%，默认止盈 {guards['take_profit_pct']}%。",
    ]
    for p in positions:
        guard_text = (
            f"止损 {p['stop_loss_price'] or '未知'} · 止盈 {p['take_profit_price'] or '未知'} · "
            f"移动止盈水位 {p['trailing_stop_price'] or '未计算'}"
            if p["direct_exit_enabled"] else "自动止损止盈未启用"
        )
        lines.append(
            f"{p['symbol']} · 总持 {p['quantity']} 股 · 今日可卖 {p['available_quantity']} 股 · "
            f"T+1 锁定 {p['t1_locked_quantity']} 股 · 成本 ¥{p['avg_cost']} · {guard_text}"
        )
    for row in pending:
        lines.append(f"{row['order_id']} · {row['symbol']} · {order_status_text(row, row['state'])}")
    return {"kind": "STATUS", "read_only": True, "summary": "\n".join(lines), "pre_market_brief": {
        "market_date": moment.date().isoformat(), "sandbox_day": snapshot["sandbox_day"], "is_trading_day": open_day,
        "in_trading_session": in_session, "calendar_source": snapshot["calendar_source"],
        "calendar_coverage_warning": snapshot["calendar_coverage_warning"], "account_status": snapshot["status"],
        "execution_quote_mode": quote_mode, "autopilot_enabled": ap["enabled"], "execution_mode": ap["execution_mode"],
        "positions": positions, "pending_orders": pending, "resting_market_orders": reservations,
        "reserved_cash": snapshot["reserved_cash"], "risk_guards": guards,
    }}


def post_close_brief(sandbox_store, team_store, *, now_dt=None):
    """Report fills for the projected sandbox day and current book marks."""
    from aq_next.sandbox_calendar import next_trading_day

    moment = _market_now(now_dt)
    snapshot, orders, fills = _brief_account(sandbox_store, moment)
    sandbox_day = snapshot["sandbox_day"]
    orders_by_id = {row["order_id"]: row for row in orders}
    today_fills = [
        row for row in fills
        if (row.get("sandbox_day") or (orders_by_id.get(row.get("order_id")) or {}).get("target_trade_date")
            or (orders_by_id.get(row.get("order_id")) or {}).get("sandbox_day")) == sandbox_day
    ]
    buy = sum((Decimal(row["notional"]) for row in today_fills if row["side"] == "BUY"), Decimal(0))
    sell = sum((Decimal(row["notional"]) for row in today_fills if row["side"] == "SELL"), Decimal(0))
    fees = sum((Decimal(row["fees"]["total"]) for row in today_fills), Decimal(0))
    sell_fills = [row for row in today_fills if row["side"] == "SELL"]
    realized = (sum((Decimal(row["realized_pnl"]) for row in sell_fills), Decimal(0))
                if all(row.get("realized_pnl") is not None for row in sell_fills) else None)
    next_day = next_trading_day(date.fromisoformat(sandbox_day), sandbox_store.profile_root)
    unlocks = [{
        "symbol": p["symbol"], "unlock_quantity": p["t1_locked_quantity"],
        "expected_available_quantity": p["available_quantity"] + p["t1_locked_quantity"],
    } for p in snapshot["positions"] if p["t1_locked_quantity"]] if next_day is not None else None
    pending = [row for row in orders if row["state"] == "PENDING"]
    expired = [row for row in orders if row["state"] == "EXPIRED" and
               (row.get("target_trade_date") or row["sandbox_day"]) == sandbox_day]
    realized_text = f"¥{realized:.2f}" if realized is not None else "未知（成交记录缺少已实现盈亏）"
    lines = [
        f"【盘后复盘】沙盒交易日 {sandbox_day} · 成交 {len(today_fills)} 笔",
        f"买入额 ¥{buy:.2f} · 卖出额 ¥{sell:.2f} · 成交手续费 ¥{fees:.2f} · 当日已实现盈亏 {realized_text}",
        f"持仓账面浮动盈亏 ¥{snapshot['unrealized_pnl']}，日内变动未知（账本缺少上日盯市基线）。",
        f"当日过期 {len(expired)} 笔 · 当前未终态 {len(pending)} 笔。",
    ]
    if next_day is None:
        lines.append("日历未覆盖下一交易日，T+1 解锁日期待核对。")
    else:
        details = "、".join(f"{r['symbol']} {r['unlock_quantity']} 股" for r in unlocks)
        lines.append(f"{next_day} 预计解锁：{details or '无'}。")
    for row in expired + pending:
        lines.append(f"{row['order_id']} · {row['symbol']} · {order_status_text(row, row['state'])}")
    return {"kind": "STATUS", "read_only": True, "summary": "\n".join(lines), "post_close_brief": {
        "market_date": moment.date().isoformat(), "sandbox_day": sandbox_day, "fill_count": len(today_fills),
        "buy_amount": f"{buy:.2f}", "sell_amount": f"{sell:.2f}", "total_fees": f"{fees:.2f}",
        "realized_pnl": f"{realized:.2f}" if realized is not None else None,
        "unrealized_pnl": snapshot["unrealized_pnl"], "daily_unrealized_pnl_change": None,
        "next_trade_date": next_day.isoformat() if next_day is not None else None, "t1_unlocks": unlocks,
        "expired_orders": expired, "pending_orders": pending,
    }}
