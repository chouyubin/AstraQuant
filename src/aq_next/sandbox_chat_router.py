"""Intent dispatch for the local A-share simulation workspace."""
from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import unicodedata
from concurrent.futures import ThreadPoolExecutor, wait
from decimal import Decimal, InvalidOperation, ROUND_DOWN, localcontext
from typing import Mapping

from aq_next.ashare_symbol_resolver import AshareSymbolResolver, normalize_ashare_code_or_symbol
from aq_next.execution.lot_rules import quantity_rule_for
from aq_next.local_sandbox_paper import (
    LocalSandboxError, _buy_reserve, chat_projection, project_sandbox_order,
    require_sandbox_model_grant,
)
from aq_next.sandbox_dispatch_actions import (
    pingan_research_query, post_close_brief, pre_market_brief, recognize_pingan_query, sandbox_label, size_risk_position,
)
from aq_next.sandbox_chat_actions import change_config, change_watchlist
from aq_next.sandbox_action_policy import _READONLY_WATCH, advisor_research_request, matches_auto_trade_switch, unsafe_reason
from aq_next.sandbox_agent_runtime import (
    AgentCancelled, _check_cancelled, _local_tools, _watchlist_buy_quote, agent_stream_hooks,
)
from aq_next.sandbox_scheduled_tasks import (
    _UNCERTAIN_CREATE, format_research_market, has_compound_alert, manage_scheduled_tasks, parse_compound_research_and_schedule,
    parse_scheduled_task_command, research_market_snapshot,
)
from aq_next.sandbox_price_language import (
    parse_rule_confirmation,
    parse_sandbox_price_language,
    parse_scheduled_control_confirmation,
)
from aq_next.sandbox_multi_agent import (
    STRATEGY_STYLES, _invoke_sandbox_model, _now_iso, _resolve_model_route, _role_grant,
    _sandbox_context_budget, _sandbox_reasoning_selection, _sandbox_thread_model_context,
    fetch_market_context, run_multi_agent_meeting, run_sandbox_single_chat,
)

_MODEL_FIELDS = ("service_id", "model", "reasoning_effort", "reasoning_effort_manual")
_CONTEXT_FIELDS = ("symbol", "market_hint", "include_context", "context_tokens")
_SANDBOX_HISTORY_REQUEST = re.compile(
    r"(?:查看|查询|列出|看)?\s*(?:我的|沙盒|模拟)?\s*"
    r"(?:\d{6}\.(?:SH|SZ|BJ)\s*)?(?:买入|卖出|买单|卖单)?\s*"
    r"(?:历史(?:记录|明细)?|(?:成交|委托|订单)(?:历史|记录|明细)|交易记录)",
    re.IGNORECASE,
)
_SANDBOX_HISTORY_NEWER = re.compile(r"^(?:上一页|较新一页|更新一页)$")
_SANDBOX_HISTORY_OLDER = re.compile(r"^(?:下一页|更早一页|继续旧页)$")


_BRIEF_COMMAND = re.compile(r"(?:请|帮我|查看|生成|给我)?(?:今天|今日)?(盘前自检|开盘前检查|盘后复盘|交易复盘)(?:简报)?[。？！?!]?")
_SIZE_QUERY = re.compile(r"以损定仓|(?:测算|试算|算算|算一下|算最多|算仓位|能买多少|最多买多少).*(?:止损|仓位|最大亏|买多少)|(?:止损|最大亏).*(?:买多少|算仓位)")
_SIZE_FIELDS = {
    "buy_price": r"(?:计划买入价|买入价|买价|入场价|建仓价)",
    "stop_loss_price": r"(?:止损价|止损)",
    "take_profit_price": r"(?:止盈价|止盈)",
    "risk_pct": r"(?:最大亏损|最大亏|风险预算|风险比例|单笔风险)",
    "max_position_pct": r"(?:单票上限|仓位上限)",
}


def _risk_slots(message):
    """Read explicitly labelled prices and percentages for the offline calculator."""
    number = r"(?<![\d.])(-?\d+(?:\.\d+)?)(?![\d.])"
    slots = {}
    # Positional form binds each number to the label immediately following it.
    pair = re.search(number + r"\s*元?\s*买(?:入)?\s*" + number + r"\s*元?\s*止损", message)
    if pair:
        slots.update(buy_price=pair[1], stop_loss_price=pair[2])
    for field, label in _SIZE_FIELDS.items():
        unit = r"\s*[%％]" if field.endswith("_pct") else r"(?!\s*[%％])"
        match = re.search(label + r"\s*(?:为|是|在|设为|按|[:：])?\s*" + number + unit, message)
        if match and field not in slots:
            slots[field] = match[1]
    return slots


@chat_projection()
def _size_reply(sandbox_store, team_store, symbol, slots, runtime, payload):
    from aq_next.sandbox_multi_agent import _current_observation_price, _now_dt

    if "buy_price" not in slots and "risk_pct" in slots and "stop_loss_price" in slots:
        moment = _now_dt()
        hint = payload.get("market_hint")
        market = fetch_market_context(symbol, sandbox_snapshot=sandbox_store.status(),
                                      market_hint=hint if isinstance(hint, Mapping) and hint.get("symbol") == symbol else None,
                                      quote_fetcher=runtime["quote_fetcher"], allow_network=runtime["allow_network_quotes"])
        price = _current_observation_price(market, moment)
        if price is not None:
            result = size_risk_position({"symbol": symbol, **slots, "buy_price": price}, sandbox_store, team_store)
            result["summary"] = f"参考买价 {price} 元（{market['source']}，{market['as_of']}）。" + result["summary"]
            return result
    return size_risk_position({"symbol": symbol, **slots}, sandbox_store, team_store)


def _sandbox_history_reply(sandbox_store, message, thread_context):
    question = message.strip(" ，,。！!？? ")
    previous = (thread_context or {}).get("previous_sandbox_result") or {}
    previous_page = previous.get("history_page") if isinstance(previous, Mapping) else None
    direction = None
    if _SANDBOX_HISTORY_OLDER.fullmatch(question):
        direction = "OLDER"
    elif _SANDBOX_HISTORY_NEWER.fullmatch(question):
        direction = "NEWER"
    if direction:
        if not isinstance(previous_page, Mapping):
            return None
        cursor_key = "older_cursor" if direction == "OLDER" else "newer_cursor"
        cursor = previous_page.get(cursor_key)
        if not cursor:
            return {"kind": "STATUS", "summary": "已到历史记录边界，没有更多页面。", "history_page": previous_page}
        query = {
            "kind": previous_page["kind"], "limit": previous_page["limit"], "cursor": cursor,
            **(previous_page.get("filters") or {}),
        }
    elif _SANDBOX_HISTORY_REQUEST.fullmatch(question):
        kind = "fills" if re.search(r"成交", question) else "orders"
        symbol_match = re.search(r"(?<!\d)(\d{6}\.(?:SH|SZ|BJ))(?![A-Z])", question, re.I)
        symbol = symbol_match.group(1).upper() if symbol_match else None
        side = "BUY" if re.search(r"买入|买单", question) else "SELL" if re.search(r"卖出|卖单", question) else None
        query = {"kind": kind, "limit": 10, "symbol": symbol, "side": side}
    else:
        return None
    page = sandbox_store.history_page(**query)
    lines = []
    for row in page["items"]:
        when = row.get("filled_at") or row.get("created_at") or "时间未知"
        side = "买入" if row.get("side") == "BUY" else "卖出"
        status = row.get("state") or ("成交" if page["kind"] == "fills" else "委托")
        price = row.get("fill_price") or row.get("limit_price") or "—"
        lines.append(f"{when} {side} {row.get('symbol', '未知')} {row.get('quantity', 0)}股 @{price} · {status}")
    page_label = "成交" if page["kind"] == "fills" else "委托"
    summary = f"{page_label}历史共 {page['total_count']} 条，本页 {len(lines)} 条（每页 {page['limit']} 条）。"
    if lines:
        summary += "\n" + "\n".join(lines)
    summary += "\n" + ("可说‘下一页’查看更早记录。" if page["has_older"] else "已到最早记录。")
    if page["has_newer"]:
        summary += " 可说‘上一页’返回较新的记录。"
    return {"kind": "STATUS", "summary": summary, "history_page": page}


def sandbox_memory_reply(store, account_id, message):
    styles = {"简洁": "concise", "均衡": "balanced", "详细": "detailed"}
    question = message.strip(" 。！!？?")
    explicit = re.fullmatch(r"(?:请)?记住[：:,， ]*(?:以后|今后)?(?:请|都)?(?:用)?(简洁|均衡|详细)(?:的?方式)?(?:回答|回复)", question)
    if explicit:
        style = explicit[1]
        value = store.save_account_preference(account_id=account_id, key="answer_style", value=styles[style])
        return {"kind": "STATUS", "summary": f"已保存沙盒答复偏好：{style}。", "preference": value}
    if re.fullmatch(r"(?:请)?(?:查看|读取|告诉我)(?:已保存的|我的)?(?:沙盒)?长期偏好", question):
        items = store.list_account_preferences(account_id=account_id)
        selected = next((row["value"] for row in items if row["key"] == "answer_style"), None)
        style = next((name for name, value in styles.items() if value == selected), None)
        summary = f"沙盒长期答复偏好为{style}。" if style else "当前未保存沙盒长期答复偏好。"
        return {"kind": "STATUS", "summary": summary, "preferences": items}
    return None


_CONFIG_FIELDS = {
    "单笔金额上限": "max_single_order_amount", "单笔上限": "max_single_order_amount",
    "单票仓位上限": "max_position_pct", "单股仓位上限": "max_position_pct", "仓位上限": "max_position_pct",
    "全局止损": "stop_loss_pct", "全局止盈": "take_profit_pct",
    "回撤熔断": "drawdown_circuit_pct", "异动阈值": "price_alert_pct",
    "每日自动交易上限": "max_daily_auto_trades", "盘中轮询间隔": "poll_interval_minutes",
    "巡检间隔": "poll_interval_minutes", "轮询间隔": "poll_interval_minutes",
}
_STRATEGY_FIELDS = {
    "目标仓位": "target_position_pct", "仓位": "target_position_pct",
    "止损价": "stop_loss_price", "止盈价": "take_profit_price",
    "止损": "stop_loss_pct", "止盈": "take_profit_pct",
    "建仓下限": "entry_low", "建仓上限": "entry_high",
}
_NUMBER = r"\d+(?:\.\d+)?"
_EDIT = r"\s*(?:调整为|调整到|设为|设置为|调到|改成|改为|改到|改|调整|设成|设|降到|提高到|上限|为|到|至|[:：=])?\s*[¥￥]?\s*"
_STRATEGY_EDIT = re.compile(r"调整|改(?:[成为到]|(?=\s*\d))|修改|微调|设(?:[置为成]|(?=止损|止盈|仓位|目标仓位))|调到|降到|提高到")
_STRATEGY_STYLE_PATTERNS = (
    (re.compile(r"(?:风格|策略).{0,6}(?:保守|稳健(?:防御)?|防守)|切(?:换)?(?:至|到|为)?保守"), "VALUE_DEFENSIVE"),
    (re.compile(r"(?:风格|策略).{0,6}(?:均衡|波段|中性)|切(?:换)?(?:至|到|为)?(?:均衡|波段)"), "BALANCED_SWING"),
    (re.compile(r"(?:风格|策略).{0,6}(?:激进|动量|进攻|短线)|切(?:换)?(?:至|到|为)?(?:激进|动量|短线)"), "TREND_MOMENTUM"),
)
_GUIDANCE_EDIT = re.compile(r"(?:(?:交易|操作|风控)?纪律|补充规则|记住(?:规则)?|以后(?:都)?)\s*[：:]?\s*(.+)")
_UNDO_CMD = re.compile(r"^(?:请|帮我)?(?:撤回(?:刚才|刚刚|上一步|上一条)?(?:的)?(?:操作|修改|变更)?|撤销(?:刚才|刚刚|上一步|上一条|这次)?(?:的)?(?:操作|修改|变更)?|取消(?:刚才|上一步)(?:的)?(?:操作|修改))[。！!]?$")
_CLEAR_WATCHLIST = re.compile(r"(?:清空|移除全部|移出全部|删除全部|全部移除|全部移出).{0,6}(?:自选|关注|盯盘池)")
_WATCHLIST_ALL = r"(?:(?:我的|当前)\s*)?(?:自选(?:股|池|列表)?|关注(?:池|列表)?|盯盘池)(?:\s*(?:里|中)(?:的)?\s*(?:全部|所有)?\s*(?:股票|标的|个股)?)?"
_CLEAR_WATCHLIST_COMMAND = re.compile(
    rf"(?:(?:请|帮我|给我|现在|立即|直接|先|确认|执行)\s*)*"
    rf"(?:(?:清空|(?:移除|移出|删除|删掉)\s*(?:全部|所有)|全部\s*(?:移除|移出|删除))\s*{_WATCHLIST_ALL}|"
    rf"(?:把|将)\s*(?:(?:全部|所有)\s*)?{_WATCHLIST_ALL}\s*(?:(?:都|全|全部)\s*)?(?:清空|移除|移出|删除|删掉))"
    r"\s*吧?[。！!\s]*"
)
_SCOPE_WATCHLIST = re.compile(r"(?:我的|当前|全部|所有)?(?:自选(?:股|池)?|关注(?:池|列表)?|盯盘池)(?:里的?|中的?)?(?:全部|所有)?(?:股票|标的|个股)?")
_SCOPE_POSITIONS = re.compile(r"(?:我的|当前|全部|所有)?(?:持仓|仓位|手里的?|组合)(?:里的?|中的?)?(?:全部|所有)?(?:股票|标的|个股)?")
_SCOPE_ALL = re.compile(r"全部|所有|全量|都")
_RESEARCH = re.compile(r"分析|研判|研究|对比|比较|建策|制[定订].{0,6}策略|做策略|复盘|重研|联席|体检|诊断|值不值得|能不能买|可以买|买不买|卖不卖|该不该[买卖]|要不要[买卖]|怎么样|怎么看|如何(?:买|卖|操作)|(?:买入|卖出).{0,4}(?:建议|策略)|投资建议")
_TEAM_LIST_INTRO = re.compile(
    r"^(?:请\s*为|帮我\s*[给为]|为)\s*(?=.+?(?:[、,，/]|以及|和|与).+?(?:对比|比较|制[定订]策略|建策|分析|研究|研判))"
)
_RESEARCH_CONTEXT_INTRO = re.compile(r"^(?:(?:请帮我|请|帮我)\s*)?(?:结合|基于|根据)\s*")
_RESEARCH_METRIC = r"(?:近期|最近|最新|短期)?(?:量价(?:关系|走势)?|均线(?:走势|形态)|成交量(?:变化|走势)?|(?:股价|行情)走势|技术(?:指标|走势))"
_RESEARCH_CONTEXT = re.compile(
    rf"(?:的\s*)?{_RESEARCH_METRIC}(?:\s*(?:以及|和|与|及|、)\s*{_RESEARCH_METRIC})*"
    r"(?=\s*(?:$|[，,。！？!?；;]|分析|研判|研究|制定|建策))"
)
_CHART_REFERENCE = re.compile(r"当前(?:的)?(?:图表|图上(?:的)?标的|图|K线)|(?:图上|图中)(?:的)?(?:这只|标的|股票)", re.I)
_PREVIOUS_RESEARCH = re.compile(r"(?:上一[轮次]|上轮|上次|刚才|刚刚|前面)(?:的|那|这|提到|讨论|研究过|分析过|研究|分析){0,4}(?:[只支]|股票|个股|票|标的|联席|研究|结论|结果)")
_SINGLE_STOCK_REFERENCE = re.compile(r"此股|这只股(?:票)?|这个股(?:票)?|该股|那只股(?:票)?|"
                                     r"刚才买的那只|刚买的那只|刚下单的那只|上面那只|前面那只")
_MULTIPLE_STOCK_REFERENCE = re.compile(r"这(?P<count>两|几)[只支]股(?:票)?")
_RECENT_ORDER_QUERY = re.compile(
    r"(?:请|帮我)?(?:查(?:询|一下)?|看看|查看)?\s*(?:刚才那笔(?:委托|订单|单)?|刚(?:才)?下的(?:那笔)?单|"
    r"上一笔(?:委托|订单|单)|刚才的(?:委托|订单|单))\s*(?:成交(?:了)?(?:吗|没有|没)?|"
    r"(?:有没有|是否)成交|(?:的)?(?:成交)?状态(?:怎么样|如何)?)[。！？!?\s]*"
)
_TOPIC = re.compile(r"(?<!自)选股(?!\s*持仓)|找股|荐股|(?:帮我|请)?(?:找|筛选?|挑)(?:选)?\s*(?:\d+|[一二两三四五六七八九十几])\s*只|推荐.{0,24}(?:股|标的|公司|股票)|(?:找|挑|筛).{0,18}(?:股|标的|公司|股票)|有哪些.{0,16}(?:股|标的|公司|股票)")
_TOPIC_RECOMMENDATION = re.compile(r"(?:板块|行业|概念|主题).{0,36}(?:最有潜力|潜力股|推荐股|热门股|哪[些只].{0,12}值得)")
_TOPIC_WATCHLIST = re.compile(r"(?:加(?:入|进)?|添(?:加)?|同步|纳入).{0,8}自选|自选.{0,5}添加|关注[。！!\s]*$")
_ADD = re.compile(r"加(?:入|进)(?:到)?(?:我的)?自选|添加|加自选|加入(?:到)?盯盘池|同步.{0,8}(?:盯盘池|自选)|关注(?!池|列表)|纳入|盯一下")
_REMOVE = re.compile(r"移出|移除|删除.{0,16}自选|从.{0,16}(?:自选|盯盘池).{0,8}(?:删[除掉]?|去掉)|取消关注|删掉|剔除|不要.{0,8}了")
_BUY_ORDER_VERB = r"买入|买|加仓|增持|补仓|建仓|追买|加买|增仓|加到|补到|买到|(?:持仓|持股|仓位|再)?追加(?!\s*(?:模拟)?资金)"
_SELL_ORDER_VERB = r"卖出|卖|清仓|减仓|减半仓|减持|减到|卖到|降到"
_ORDER = re.compile(
    r"买入|卖出|下单|清仓|减仓|加仓|增持|补仓|建仓|增仓|减持"
    r"|(?:持仓|持股|仓位|再)追加(?!\s*(?:模拟)?资金)"
    r"|追加(?:到|至)\s*(?:\d+|[零一二两三四五六七八九十百千]+)\s*(?:股|手)?"
    r"|(?:帮我|给我|直接|立即|确认|试探|拿\d+(?:\.\d+)?[万元块]?)[买卖]|^[买卖]|[买卖](?:一点|点)?\s*\d+\s*(?:股|手|元|万|块)|卖(掉|出)?一半|减半仓"
)
_WATCHLIST_BUY_FOLLOWUP = re.compile(
    r"(?:请帮我|请|帮我)?\s*(?:(?:把|刚才的|这|那|上面)\s*)?"
    r"(?P<scope>(?:(?:当前|我的|全部|所有)?(?:自选(?:股|池|列表)?|盯盘池)(?:里|中的?)?(?:全部|所有)?(?:股票|标的|个股)?))?\s*"
    r"(?:(?P<count>\d+|[一二两三四五六七八九十])\s*只(?:股票)?\s*)?"
    r"(?P<each>分别|各自|各|每只|都|合计|总共|一共|共)?\s*(?:购买|买入|买)\s*"
    r"(?P<quantity>\d+|[零一二两三四五六七八九十百千]+)\s*股"
    rf"(?:[，,]?\s*限价\s*(?P<price>{_NUMBER})\s*元)?[。！!]?"
)
_RETRY_FAILED_BATCH = re.compile(r"(?:重试|重新提交|再试).{0,8}(?:失败项|失败的(?:股票|标的|订单)|未成功项)")
_TOTAL_BUDGET = re.compile(r"一共|合计|总共|总预算|累计预算|总额")
_EACH_BUY = re.compile(r"(?:各自?|每只)\s*(?:买入?|购买|加仓)")
_BUDGET_PREFIX = rf"(?:{_TOTAL_BUDGET.pattern}|预算|金额|投入)"
_CHINESE_AMOUNT = r"[零一二两三四五六七八九十百千]+"
_COMPOUND_AMOUNT = rf"{_CHINESE_AMOUNT}万{_CHINESE_AMOUNT}"
_BUDGET_NUMBER = rf"(?:\d{{1,3}}(?:[,，]\d{{3}})+(?:\.\d+)?|{_NUMBER}|{_CHINESE_AMOUNT})"
_MONEY_AMOUNT = rf"(?:{_COMPOUND_AMOUNT}\s*(?:元|块钱?)|{_BUDGET_NUMBER}\s*(?:[万千](?:元|块钱?)?|元|块钱?))"
_MONEY_END = rf"(?![\d.]|[,，]\d|\s*(?:[年月日股手万千元块钱%％成]|\.(?i:SH|SZ|BJ)|[-/]\s*\d|{_CHINESE_AMOUNT}\s*[股手]))"
_BUDGET_AMOUNT = re.compile(
    rf"{_BUDGET_PREFIX}\s*(?:(?:为|是|共|买入?|购买|加仓)\s*)?[¥￥]?\s*"
    rf"(?P<labelled>{_COMPOUND_AMOUNT}(?:\s*(?:元|块钱?))?|{_MONEY_AMOUNT}|{_BUDGET_NUMBER}){_MONEY_END}|"
    rf"(?:给你|拿|用)\s*[¥￥]?\s*(?P<spend>{_MONEY_AMOUNT}|{_BUDGET_NUMBER}){_MONEY_END}(?:\s*金额)?|"
    rf"(?<![\d.])(?<!\d[,，])(?P<unit>{_MONEY_AMOUNT}){_MONEY_END}(?:\s*金额)?"
)
_NON_BUDGET_PREFIX = re.compile(r"(?:[-−负]|(?:限价|股价|单价|每股|买一价|卖一价|每只)\s*[为按¥￥:：]?)\s*$")
_ALLOCATION_LIMIT = re.compile(
    rf"限价|每股\s*(?:上限|不超过|不高于|最多|≤|<=)?\s*[¥￥]?\s*{_NUMBER}|单价|股价|最高(?:买入)?价|"
    rf"(?:价格|价位)\s*(?:最高|不高于|不超过|低于|最多|为|是|[：:])?\s*[¥￥]?\s*{_NUMBER}|"
    rf"{_NUMBER}\s*(?:元|块)\s*[/／]股|@\s*{_NUMBER}|"
    rf"(?:按|以)\s*[¥￥]?\s*{_NUMBER}(?![\d.]|\s*[万千%％成:：比/年月日股手])"
)
_RATIO_VALUE = rf"[+\-−＋－负]?\s*{_NUMBER}"
_RATIO_SIGNS = str.maketrans("−＋－负", "-+--")
_CASH_FRACTION = re.compile(rf"半仓|可用资金(?:的)?一半|({_RATIO_VALUE}|[一二两三四五六七八九十]+)成仓|({_RATIO_VALUE})[%％]资金")
_BUDGET_RATIO = re.compile(rf"按\s*{_RATIO_VALUE}(?:\s*[:：比/]\s*{_RATIO_VALUE})+(?![\d.%％])")
_BUDGET_PERCENTAGES = re.compile(
    rf"{_RATIO_VALUE}\s*[%％](?:\s*(?:和|与|、|及|/|，|,)\s*{_RATIO_VALUE}\s*[%％])+"
)
_EQUAL_SPLIT = re.compile(r"平分|平均分给?|均分")
_SUBJECTIVE = re.compile(r"合适的话|可以的话|值得买的话|看着行就|没问题再")
_RANK_REMOVE = re.compile(r"最弱|表现最差|跌得最多|跌幅最大")
_LOSS_RANK = re.compile(r"(?:浮?亏损?|亏得)最多")
_PROCEEDS_LINK = re.compile(
    r"换成|卖完(?:后)?[，,\s]*(?:再)?(?=买)|(?:用|拿)?\s*卖出(?:的)?(?:钱|资金|净?所得|净?到账|回款)|"
    r"(?:用|拿)(?:全部)?(?:实际)?(?:净到账|到账款|成交款|净所得)"
)
_BUDGET_COLLOQUIAL = re.compile(r"(?:按\s*)?([一二两三四五六七八九十]{2})\s*分(?!配|成)")
_BUDGET_SPLIT_NOISE = re.compile(r"按|把|买入|买|建仓|下单|分配|分成|分别")
_DELEGATED_ALLOCATION = re.compile(r"(?:自己|自主|帮我|按你(?:的)?判断|由你|你来)\s*分配")
_BUY_ALL_WATCHLIST = re.compile(
    r"(?:购买|买入|买)\s*(?:我(?:的)?\s*)?(?:全部|所有)\s*(?:我(?:的)?\s*)?自选|"
    r"自选(?:股|池|列表)?\s*(?:全部|全都|都)\s*(?:帮我\s*)?(?:购买|买入|买)"
)


def _budget_values(message):
    return {
        value
        for match in _BUDGET_AMOUNT.finditer(message)
        if not (_NON_BUDGET_PREFIX.search(message[:match.start()])
                or re.match(r"\s*(?:[/／]股|每股)", message[match.end():]))
        for value in _grounded_numbers(match[0], field="amount")
    }


def _budget_amount(message):
    values = _budget_values(message)
    if len(values) == 1:
        amount = values.pop()
        if 0 < amount <= Decimal("50000000"):
            return amount.quantize(Decimal("0.01"), rounding=ROUND_DOWN) or None
    return None


def _fixed_budget_split(message):
    return (_BUDGET_PERCENTAGES.search(message) or _BUDGET_RATIO.search(message)
            or _BUDGET_COLLOQUIAL.search(message))


def _budget_split_terms(message):
    amount = _budget_amount(message)
    ratio = _fixed_budget_split(message)
    if amount is None or ratio is None:
        return None
    if ratio.re is _BUDGET_COLLOQUIAL:
        shares = [Decimal(_share_quantity(char)) for char in ratio[1]]
    else:
        text = ratio[0].translate(_RATIO_SIGNS)
        shares = [Decimal(re.sub(r"\s", "", value)) for value in re.findall(_RATIO_VALUE, text)]
    with localcontext() as precision:
        precision.prec = max(precision.prec, len(ratio[0]))
        total_share = sum(shares)
    if min(shares) <= 0:
        return None
    if ratio.re is _BUDGET_PERCENTAGES:
        if len(shares) != len(re.findall(r"[%％]", message)) or total_share != Decimal("100"):
            return None
        percentages = shares
    else:
        percentages = [share * Decimal("100") / total_share for share in shares]
    return {"total_budget": amount.quantize(Decimal("0.01")), "percentages": percentages}
_ORDINAL_ORDER = re.compile(r"(?:^|[，,。；;、\s])(?:请|帮我|把|将|先)*\s*第[一二两三四五六七八九十\d]+\s*只(?:股票|标的)?\s*(?:先|再)?\s*(?:购买|买[入]?|卖[出]?|下单|清仓|加仓|减仓)")
_GROUP_SELL = re.compile(
    r"(?:请帮我|请|帮我)?\s*(?:(?:把|将)\s*)?(?:这|那|刚才的)?\s*"
    r"(\d+|[一二两三四五六七八九十])\s*只(?:股票|标的)?\s*(?:分别|各自|各|每只)\s*"
    rf"卖(?:出|掉)?\s*(\d+)\s*(股|手)(?:[，,]?\s*限价\s*({_NUMBER})\s*元)?[。！!]?"
)
_CHINESE_DIGITS = {word: number for number, word in enumerate("一二三四五六七八九", 1)}
_CHINESE_DIGITS["两"] = 2
_NAMED_PURCHASE = re.compile(
    r"(?:请帮我|请|帮我)?\s*购买\s*(?P<target>\d{6}(?:\.(?:SH|SZ|BJ))?|[^\d\s].*?)\s*"
    r"(?P<quantity>\d+|[零一二两三四五六七八九十百千]+)\s*股[。！!]?", re.I
)
_CHINESE_QUANTITY = re.compile(
    r"(?:(?P<thousands>[一二两三四五六七八九])千)?"
    r"(?:(?P<hundreds>[一二两三四五六七八九])百)?"
    r"(?P<zero>零)?(?:(?P<tens>[一二三四五六七八九])?(?P<ten>十))?"
    r"(?P<ones>[一二两三四五六七八九])?"
)
_FULL_AUTO = re.compile(r"全自动|FULL[\s_-]*AUTO", re.IGNORECASE)
_STATUS = re.compile(r"当前|查看|查询|状态|看[一下看]*|多少|哪些|几个|如何|怎么样|是否|有没有|列出|还剩")
_STATUS_WATCHLIST = re.compile(r"自选|关注(?:池|列表)|选股(?=\s*持仓)")
_STATUS_POSITIONS = re.compile(r"持仓|仓位|持有的股票")
_STATUS_TARGET = re.compile(r"持仓|仓位|资金|余额|现金|盈亏|订单|风控|自选|盯盘|策略卡?|沙盒")
_INVENTORY_ITEM = (
    r"(?:选股\s*持仓|持仓|仓位|持有的股票|自选(?:股|池|列表)?|关注(?:池|列表))"
    r"(?:里|中)?(?:的?(?:列表|清单|明细|股票|标的|个股))?"
)
_INVENTORY_QUERY = re.compile(
    r"(?:请(?:问|帮我)?|帮我|给我)?\s*(?:查(?:询|看|找|一下)?|看(?:看|一下)?|列出|告诉我)?\s*"
    r"(?:(?:我|当前|现在|本地|沙盒|账户|全部|所有)的?\s*)*"
    r"(?:(?:有|还有)(?:哪些|什么|多少|几只)\s*)?"
    rf"{_INVENTORY_ITEM}(?:\s*(?:[，,、]|以及|和|与|及)\s*{_INVENTORY_ITEM})*"
    r"(?:\s*(?:都|一共)?(?:有|还有)(?:哪些|什么|多少|几只)(?:只)?(?:股票|标的|个股)?)?"
    r"(?:\s*(?:的|等)?(?:相关)?(?:信息|情况|明细|列表))?\s*[。！!？?]*"
)
_OFF = re.compile(r"关闭|关掉|关(?=全自动|自动交易|自动盯盘)|暂停|停用|禁用|停止|取消|切换.{0,6}半自动|不要全自动|别开(?:启)?全自动")
_ON = re.compile(r"开启|打开|启用|恢复|启动|切换(?:至|到|为)?")
_MONITOR = re.compile(r"盯盘|监控")
_START_STOCK_MONITOR = re.compile(r"^(?:实行|进行|开始)(?:自动)?(?:盯盘|监控)$")
_PCT = Decimal("100")
_PORTFOLIO_TIMEOUT = 180



_PLAN_ACTIONS = {
    "add_watchlist": "ADD", "remove_watchlist": "REMOVE", "toggle_watchlist": "TOGGLE",
    "update_strategy": "STRATEGY", "update_config": "CONFIG", "undo_last": "UNDO",
    "discover_topic": "TOPIC", "stage_order": "ORDER", "run_research": "TEAM",
    "query_status": "STATUS", "single_chat": "SINGLE",
}
_PLAN_REQUEST = re.compile(
    r"(?:交易|下单|盯盘|止损|止盈|仓位|持仓|资金|自选|策略|风格|纪律|还没建策|浮亏|浮盈|买|卖)"
)
_NO_RESEARCH = re.compile(r"(?:不要|先不|先别|别|无需|不用|不必|暂不)(?:帮我|给我)?(?:分析|研判|研究|建策|制定.{0,4}策略)")
_NO_ORDER = re.compile(r"(?:不要|先不|先别|别|无需|不用|不必|暂不)(?:帮我|给我|直接|现在)?(?:下单|买[入]?|卖[出]?|加仓|追仓|减仓|平仓|清仓)")


_NEGATED_ACTION = re.compile(
    r"(?:不要|先不|先别|别|无需|不用|不必|暂不|不想)\s*(?:帮我|给我|直接|现在|再|去|把|将)*\s*"
    r"(?:冷静期\s*(?:改|调)|清空|移出|移除|删除|删掉|取消关注|撤单|撤销|取消.{0,12}(?:挂单|委托|订单)|"
    r"开启|打开|启用|恢复|启动|关闭|关掉|暂停|停止|停用|禁用|改|调整|修改|设置|设为|切换|添加|加入|关注|加自选)"
)
_ACCOUNT_CHECK = re.compile(r"体检.{0,20}(?:沙盒|账户)|(?:沙盒|账户).{0,8}体检")
_CONDITIONAL = re.compile(r"如果|假如|假设|要是|倘若|万一")
_ACTION_QUESTION = re.compile(
    r"(?:[？?]|吗[。]?)\s*$|会怎样|会发生什么|有什么(?:影响|后果)|能否|可以吗|行不行|"
    r"(?:多少|几何|怎么算).{0,4}(?:费用|手续费|佣金)|(?:费用|手续费|佣金).{0,4}(?:多少|几何|怎么算)|"
    r"^(?:请问\s*)?(?:是否|能不能|可不可以|要不要|该不该|怎么|如何|为什么|想了解)"
)
_WATCHLIST_CLEAR_QUESTION = re.compile(r"会(?:怎样|怎么样|如何)|什么意思|什么含义|有何(?:影响|后果)|怎么理解|(?:清空|移除).{0,16}(?:会不会|是否会)")
_CANCEL_VERB = r"(?:撤单|撤掉|撤销|取消)"
_CANCEL_ORDER = re.compile(r"(?:撤单|撤掉|撤销|取消).*?(?:挂单|买单|卖单|委托|订单|SBX-O-)|(?:挂单|买单|卖单|委托|订单).*?(?:都撤|撤单|撤掉|撤销|取消)|撤单", re.I)
_ORDER_ID = re.compile(r"(?<![A-Z0-9])SBX-O-(?:[0-9A-F]{16}|[0-9A-F]{8})(?![A-Z0-9])", re.I)
_RULE_LANGUAGE_NOISE = re.compile(
    r"(?:(?:(?:连续|持续)?[一二两三四五六七八九十\d]+\s*(?:根|条)\s*\d*\s*(?:分钟|五分钟)?(?:K线|线))|"
    r"(?:[一二两三四五六七八九十\d]+)\s*(?:日均线|日线|分钟线)|"
    r"(?:连续|持续|根|条|K线|分钟线|分钟|收盘价|收盘|收在|开盘后|开盘|收盘前|下个交易日|下一交易日|上方|下方|或者|或|要么|任一条件|满足其一|且|并|同时)|"
    r"(?:当日|今天|今日|当天)(?:有效|内|之前|以前)?|(?:最多|至多|不超过)(?:触发)?\d+次|"
    r"(?:提醒|通知|提示|规则|股价|价格|阈值|上穿|下穿|穿越|突破|站上|跌破|跌到|涨到|跌超|涨超|达到|触及|超过|高于|低于|"
    r"以下|以上|至少|至多|不低于|不高于|放量|缩量|站稳|均线|日线|才|明天|明日|后天|买入|买进|卖出|买|卖|接|股|手|元|如果|假如|假设|要是|倘若|万一|"
    r"请|帮我|创建|设置|暂停|恢复|取消|删除|停用|停止|查询|查看|列出|哪些|状态|会话|总额|预算|限价|总共|先|再|\d+|\s|[，,。.!！?？:：;；]))+",
    re.I,
)


def _unknown_price_rule_targets(mentions):
    unknown = []
    for row in mentions.get("unresolved", []):
        query = re.sub(r"\s+", "", str(row.get("query") or ""))
        if query and not _RULE_LANGUAGE_NOISE.fullmatch(query):
            unknown.append(query)
    return unknown


def _price_rule_target_mentions(resolver, message):
    codes = []
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    def code_token(index):
        value = index
        chars = []
        while True:
            chars.append(alphabet[value % 26])
            value = value // 26 - 1
            if value < 0:
                break
        return "ZXCODE" + "".join(reversed(chars)) + "ZX"
    def save_code(match):
        codes.append(match.group())
        return code_token(len(codes) - 1)
    text = re.sub(r"(?<!\d)\d{6}(?:\.(?:SH|SZ|BJ))?(?!\d)", save_code, message, flags=re.I)
    text = _RULE_LANGUAGE_NOISE.sub(" ", text)
    for index, code in enumerate(codes):
        text = text.replace(code_token(index), code)
    return resolver.extract_mentions_from_text(text)


def _price_rule_reply(*, message, payload, thread_context, team_store, resolver, profile_root=None):
    """Handle deterministic price-rule drafts and controls without changing order routing."""
    from aq_next.sandbox_watchlist_rules import dynamic_reply
    dynamic = dynamic_reply(message, payload, thread_context, team_store)
    if dynamic is not None:
        return dynamic
    history_query = re.fullmatch(
        r"\s*查看规则\s*(PR-[0-9A-F]+)?\s*执行记录(?:\s*早于\s*(PRL-[0-9A-F]+))?\s*", message, re.I,
    )
    if history_query:
        rule_id, cursor = (value.upper() if value else None for value in history_query.groups())
        page = team_store.get_price_rule_history(rule_id=rule_id, before_id=cursor, limit=10)
        entries = [
            f"{row['at']} {row['symbol']} · {row['summary']}"
            + (f" · 委托 {row['order_receipt']['order_id']}" if (row.get('order_receipt') or {}).get('order_id') else "")
            for row in page["history"]
        ]
        next_query = (f"查看规则 {rule_id or ''} 执行记录 早于 {page['next_before_id']}"
                      if page["has_more"] else None)
        summary = "\n".join(entries) or "当前账户在此范围内还没有规则执行记录。"
        if next_query:
            summary += f"\n更早的记录可发送「{next_query}」。"
        return {"kind": "RULE_HISTORY", "summary": summary, "history": page["history"],
                "next_query": next_query, "thread_id": payload.get("thread_id")}
    parsed = parse_sandbox_price_language(message)
    tomorrow_window = (parsed and parsed["kind"] == "draft" and parsed.get("action") == "ALERT"
                       and re.search(r"(?:明天|明日)\s*(?:开盘|收盘)", message))
    if tomorrow_window:
        parsed = parse_sandbox_price_language(re.sub(r"明天|明日", "下个交易日", message, count=1))
    previous = (thread_context or {}).get("previous_sandbox_result") or {}
    prior_receipt = previous.get("price_rule") if isinstance(previous, Mapping) else None
    prior_rule = prior_receipt.get("rule") if isinstance(prior_receipt, Mapping) else None
    scheduled_draft_id = parse_scheduled_control_confirmation(message)
    if scheduled_draft_id:
        card = previous.get("confirmation") if previous.get("kind") == "RULE_SCHEDULE_CONFIRM" else None
        if (not isinstance(card, Mapping) or card.get("draft_id") != scheduled_draft_id
                or card.get("account_id") != team_store.account_id
                or card.get("session_id") != payload.get("thread_id")):
            return {"kind": "RULE_STATUS", "summary": "当前账户与会话没有这张待确认的未来恢复安排。"}
        command_key = "PRICE-RULE-SCHEDULE-" + hashlib.sha256(scheduled_draft_id.encode("ascii")).hexdigest()[:32]
        result = team_store.schedule_price_rule_control(
            card["rule_id"], "RESUME", card["effective_date"], command_key=command_key,
        )
        scheduled = result.get("scheduled_control") or {}
        return {"kind": "RULE_RECEIPT", "action": "schedule_resume",
                "summary": f"已登记恢复安排 {scheduled.get('schedule_id')}：规则 {scheduled.get('rule_id')} 将在 {scheduled.get('effective_date')} 的实际交易日巡检时恢复。取消时请提供安排编号。",
                "scheduled_control": result, "thread_id": payload.get("thread_id")}
    draft_id = parse_rule_confirmation(message)
    if draft_id:
        card = previous.get("confirmation") if previous.get("kind") == "RULE_CONFIRM" else None
        if (not isinstance(card, Mapping) or card.get("draft_id") != draft_id
                or card.get("account_id") != team_store.account_id
                or card.get("session_id") != payload.get("thread_id")):
            return {"kind": "RULE_STATUS", "summary": "当前账户与会话没有这张待确认的规则草稿。"}
        from datetime import datetime
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo("Asia/Shanghai")).date().isoformat()
        rule = card.get("rule") or {}
        if str(rule.get("valid_until") or "") < today:
            return {"kind": "RULE_STATUS", "summary": "这张规则草稿已过有效期，请重新描述并预览。"}
        command_key = "PRICE-RULE-" + hashlib.sha256(draft_id.encode("ascii")).hexdigest()[:32]
        result = team_store.create_price_rule({**rule, "session_id": payload["thread_id"], "command_key": command_key})
        created = result.get("rule") or {}
        return {"kind": "RULE_RECEIPT", "action": "create",
                "summary": f"规则 {created.get('rule_id')} 已登记并启用。后续自然巡检会读取新鲜行情；买卖触发仍受沙盒自动交易开关和风控约束。",
                "price_rule": result}

    if parsed is None:
        return None
    if parsed["kind"] == "scheduled_control_cancel":
        session_id = payload.get("thread_id")
        if not session_id:
            return {"kind": "RULE_STATUS", "summary": "请在原桌面或微信会话中取消未来恢复安排。"}
        view = team_store.status().get("price_rules") or {}
        schedules = [row for row in view.get("scheduled_controls", []) if row.get("status") == "SCHEDULED"]
        schedule_id = parsed.get("schedule_id")
        rule_id = parsed.get("rule_id")
        if not schedule_id and not rule_id:
            prior_schedule = previous.get("scheduled_control") if isinstance(previous, Mapping) else None
            if isinstance(prior_schedule, Mapping):
                prior_schedule = prior_schedule.get("scheduled_control") or prior_schedule
            if isinstance(prior_schedule, Mapping):
                schedule_id = prior_schedule.get("schedule_id")
        if not schedule_id and rule_id:
            matches = [row for row in schedules if row.get("rule_id") == rule_id]
            if len(matches) != 1:
                return {"kind": "RULE_STATUS", "summary": "该规则没有唯一的待执行恢复安排；请提供安排编号 PRSC-…。"}
            schedule_id = matches[0]["schedule_id"]
        if not schedule_id or not any(row.get("schedule_id") == schedule_id for row in schedules):
            return {"kind": "RULE_STATUS", "summary": "没有找到这条待取消的未来恢复安排。"}
        command_key = "PRICE-RULE-SCHEDULE-CANCEL-" + hashlib.sha256(
            f"{session_id}|{schedule_id}|{message}".encode("utf-8")
        ).hexdigest()[:32]
        result = team_store.cancel_scheduled_price_rule_control(schedule_id, command_key=command_key)
        return {"kind": "RULE_RECEIPT", "action": "cancel_scheduled_resume",
                "summary": f"已取消未来恢复安排 {schedule_id}。", "scheduled_control": result,
                "thread_id": session_id}

    if parsed["kind"] == "scheduled_control_draft":
        session_id = payload.get("thread_id")
        if not session_id:
            return {"kind": "RULE_STATUS", "summary": "请在原桌面或微信会话中预览并确认未来恢复安排。"}
        view = team_store.status().get("price_rules") or {}
        rules = view.get("rules", [])
        rule_id = parsed.get("rule_id")
        if not rule_id and isinstance(prior_rule, Mapping) and re.search(r"(?:它|这条|这个)(?:规则)?", message):
            rule_id = prior_rule.get("rule_id")
        if not rule_id:
            mention = _price_rule_target_mentions(resolver, message)
            if mention.get("ambiguous"):
                return {"kind": "RULE_STATUS", "summary": "规则标的存在歧义，请补充证券简称或代码。", "candidates": mention["ambiguous"]}
            symbols = {row["symbol"] for row in mention.get("resolved", [])}
            candidates = [row for row in rules if row.get("symbol") in symbols]
            if len(candidates) != 1:
                return {"kind": "RULE_STATUS", "summary": "请提供已暂停规则的编号；若按股票简称匹配，必须只有一条规则。"}
            rule_id = candidates[0]["rule_id"]
        rule = next((row for row in rules if row.get("rule_id") == rule_id), None)
        if rule is None:
            return {"kind": "RULE_STATUS", "summary": "这条规则不属于当前本地沙盒账户。"}
        if rule.get("status") != "PAUSED":
            return {"kind": "RULE_STATUS", "summary": "只有已暂停规则可以安排未来恢复；当前没有修改规则。"}
        from datetime import date, datetime, timedelta
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
        try:
            requested_date = (date.fromisoformat(parsed["effective_date"]) if parsed.get("effective_date")
                              else today + timedelta(days=int(parsed["relative_days"])))
        except (KeyError, ValueError, TypeError):
            return {"kind": "RULE_STATUS", "summary": "没有读懂未来恢复日期；请明确日期，例如“明天”。"}
        from aq_next.sandbox_calendar import next_trading_day, trading_day
        try:
            day_status = trading_day(requested_date, profile_root=profile_root)
        except (OSError, ValueError):
            day_status = None
        if day_status is None:
            return {"kind": "RULE_STATUS", "summary": "该日期超出已核验交易日覆盖，无法安排恢复。"}
        effective_date = requested_date
        adjusted_for_calendar = False
        if day_status is False:
            effective_date = next_trading_day(requested_date, profile_root=profile_root)
            if effective_date is None:
                return {"kind": "RULE_STATUS", "summary": "无法核验下一个交易日，未创建未来恢复安排。"}
            adjusted_for_calendar = True
        if effective_date <= today:
            return {"kind": "RULE_STATUS", "summary": "未来恢复日期必须晚于今天。"}
        if rule.get("valid_from", today.isoformat()) > effective_date.isoformat() or rule.get("valid_until", "") < effective_date.isoformat():
            return {"kind": "RULE_STATUS", "summary": f"规则有效期不覆盖 {effective_date.isoformat()}；为避免改变原规则条款，未创建恢复安排。"}
        pending = [row for row in view.get("scheduled_controls", [])
                   if row.get("rule_id") == rule_id and row.get("status") == "SCHEDULED"]
        if pending:
            return {"kind": "RULE_STATUS", "summary": f"该规则已有待执行安排 {pending[0]['schedule_id']}，请先取消或查看安排。"}
        draft_id = secrets.token_hex(4).upper()
        confirmation_text = f"确认安排恢复 {draft_id}"
        calendar_note = (f"“{parsed.get('day_phrase') or requested_date.isoformat()}”不是交易日，因此将在下一个已核验交易日恢复。"
                         if adjusted_for_calendar else "")
        summary = (
            f"未来恢复草稿：规则 {rule_id}（{rule['symbol']}）将在 {effective_date.isoformat()} 的实际交易日巡检时恢复。"
            f"{calendar_note}不会提前恢复；若原规则为买卖规则，之后仍须满足原来的自动交易开关、行情和风控条件。"
            f"回复“{confirmation_text}”确认；取消已登记安排需提供安排编号。"
        )
        return {"kind": "RULE_SCHEDULE_CONFIRM", "summary": summary,
                "confirmation": {"draft_id": draft_id, "confirmation_text": confirmation_text,
                                 "account_id": team_store.account_id, "session_id": session_id,
                                 "rule_id": rule_id, "action": "RESUME",
                                 "effective_date": effective_date.isoformat()}}

    if parsed["kind"] == "correction":
        card = previous.get("confirmation") if previous.get("kind") == "RULE_CONFIRM" else None
        prior = card.get("rule") if isinstance(card, Mapping) else None
        if (not isinstance(prior, Mapping) or card.get("account_id") != team_store.account_id
                or card.get("session_id") != payload.get("thread_id")):
            return {"kind": "RULE_STATUS", "summary": "当前账户与会话没有可更正的待确认规则草稿；本轮没有创建规则或委托。"}
        rule = dict(prior)
        rule.update(parsed["fields"])
        rule["origin"] = {**(rule.get("origin") or {}), "last_correction": message}
        if "threshold" in parsed["fields"]:
            value = Decimal(str(rule["threshold"]))
            if not Decimal("0.01") <= value <= Decimal("1000000") or value.as_tuple().exponent < -2:
                return {"kind": "RULE_STATUS", "summary": "更正后的价格须为 0.01 至 1000000 元且最多两位小数。"}
            rule["threshold"] = f"{value:.2f}"
        if "max_triggers" in parsed["fields"] and not 1 <= int(rule["max_triggers"]) <= 10:
            return {"kind": "RULE_STATUS", "summary": "更正后的触发次数须为 1 至 10。"}
        if "quantity" in parsed["fields"] and (int(rule["quantity"]) < 100 or int(rule["quantity"]) % 100):
            return {"kind": "RULE_STATUS", "summary": "更正后的股数须为 100 股整数倍。"}
        short_id = secrets.token_hex(4).upper()
        confirmation_text = f"确认创建规则 {short_id}"
        comparator = {"ABOVE": ">", "BELOW": "<", "AT_OR_ABOVE": "≥", "AT_OR_BELOW": "≤",
                      "CROSS_UP": "向上穿越", "CROSS_DOWN": "向下穿越"}[rule["condition"]]
        action_label = {"BUY": "买入", "SELL": "卖出", "ALERT": "提醒", "ADD": "阶梯加仓"}[rule["action"]]
        quantity_note = f"固定 {rule['quantity']} 股，" if "quantity" in rule else ""
        return {"kind": "RULE_CONFIRM", "summary": f"已更正草稿：{rule['symbol']} {comparator} ¥{rule['threshold']}，{action_label}，{quantity_note}最多触发 {rule['max_triggers']} 次；仍须回复新确认语才会创建。",
                "confirmation": {"draft_id": short_id, "confirmation_text": confirmation_text,
                                 "account_id": team_store.account_id, "session_id": payload["thread_id"],
                                 "rule": rule}}
    if parsed["kind"] == "estimate":
        return {"kind": "STATUS",
                "summary": f"按 ¥{parsed['price']} × {parsed['quantity']} 股示例估算约 ¥{parsed['amount']}；仅作条件测算，不含佣金、税费和滑点，也不代表实际成交价。本次没有创建规则或委托。",
                "price_estimate": parsed}
    if parsed["kind"] == "query":
        value = team_store.status().get("price_rules") or {}
        rules = value.get("rules", []) if isinstance(value, Mapping) else []
        rule_ids = {row["rule_id"] for row in rules}
        logs = [row for row in value.get("execution_log", []) if row.get("rule_id") in rule_ids] if isinstance(value, Mapping) else []
        scoped = {**value, "rules": rules, "execution_log": logs} if isinstance(value, Mapping) else {"rules": [], "execution_log": []}
        labels = {"ABOVE": ">", "BELOW": "<", "AT_OR_ABOVE": "≥", "AT_OR_BELOW": "≤",
                  "CROSS_UP": "上穿", "CROSS_DOWN": "下穿"}
        actions = {"BUY": "买入", "SELL": "卖出", "ALERT": "提醒"}
        items = [f"{row['rule_id']} {resolver.lookup_name(row['symbol']) or row['symbol']} {row['symbol']} "
                 f"{labels.get(row['condition'], row['condition'])} ¥{row['threshold']} {actions.get(row['action'], row['action'])} "
                 f"{sandbox_label(row['status'])}（{row['trigger_count']}/{row['max_triggers']} 次）"
                 for row in rules]
        summary = f"当前账户价格规则 {len(rules)} 条。" + (" " + "；".join(items) if items else "")
        return {"kind": "RULE_STATUS", "summary": summary, "price_rules": scoped, "execution_log": logs}
    if parsed["kind"] in {"question", "discussion"}:
        return {"kind": "RULE_STATUS", "summary": "这是关于条件规则的询问、讨论或引用，本轮没有创建规则或委托。要创建规则，请直接描述一只股票、单一价格条件、动作、固定股数和当日有效期。"}
    if parsed["kind"] == "control":
        operation = parsed["action"]
        session_id = payload.get("thread_id")
        if not session_id:
            return {"kind": "RULE_STATUS", "summary": "请在原桌面或微信会话中管理价格规则。"}
        rules_view = team_store.status().get("price_rules") or {}
        account_rules = rules_view.get("rules", [])
        rule_id = parsed.get("rule_id")
        if not rule_id and re.search(r"(?:它|这条|这个)(?:规则)?", message) and isinstance(prior_rule, Mapping):
            rule_id = prior_rule.get("rule_id")
        if not rule_id:
            mention = _price_rule_target_mentions(resolver, message)
            if mention.get("ambiguous"):
                return {"kind": "RULE_STATUS", "summary": "规则标的存在歧义，请补充证券简称或代码。", "candidates": mention["ambiguous"]}
            unknown_targets = _unknown_price_rule_targets(mention)
            if unknown_targets:
                return {"kind": "RULE_STATUS", "summary": "未能识别规则标的：" + "、".join(unknown_targets) + "。请补充证券简称或代码。"}
            symbols = {row["symbol"] for row in mention.get("resolved", [])}
            if len(symbols) != 1:
                return {"kind": "RULE_STATUS", "summary": "请指定一只股票或规则编号，再暂停、恢复或取消规则。"}
            candidates = [row for row in account_rules if row.get("symbol") in symbols]
            if len(candidates) != 1:
                if candidates:
                    rows = [{"rule_id": row["rule_id"], "symbol": row["symbol"], "condition": row["condition"],
                             "threshold": row["threshold"], "action": row["action"], "status": row["status"]}
                            for row in candidates]
                    return {"kind": "RULE_STATUS", "summary": "该股票有多条规则，请用规则编号指定一条。", "rules": rows}
                return {"kind": "RULE_STATUS", "summary": "该股票没有找到价格规则。"}
            rule_id = candidates[0]["rule_id"]
        elif not any(row.get("rule_id") == rule_id for row in account_rules):
            return {"kind": "RULE_STATUS", "summary": "该规则不属于当前账户与会话。"}
        command_key = str(payload.get("command_key") or "").strip()
        if not command_key:
            command_key = "PRICE-CONTROL-" + hashlib.sha256(f"{session_id}|{message}".encode("utf-8")).hexdigest()[:32]
        result = team_store.control_price_rule(rule_id, operation,
                                               command_key=command_key[:128])
        return {"kind": "RULE_RECEIPT", "action": operation.lower(), "summary": f"规则已{'暂停' if operation == 'PAUSE' else '恢复' if operation == 'RESUME' else '取消'}。", "price_rule": result}

    # A recognized rule request is never allowed to fall through to an instant order.
    mention = _price_rule_target_mentions(resolver, message)
    if mention.get("ambiguous"):
        return {"kind": "RULE_STATUS", "summary": "规则标的存在歧义，请补充证券简称或代码。", "candidates": mention["ambiguous"]}
    unknown_targets = _unknown_price_rule_targets(mention)
    if unknown_targets:
        return {"kind": "RULE_STATUS", "summary": "未能识别规则标的：" + "、".join(unknown_targets) + "。请补充证券简称或代码。"}
    if not mention.get("resolved"):
        return {"kind": "RULE_STATUS", "summary": "请在规则描述中提供可识别的 A 股证券简称或代码。"}
    if len(mention["resolved"]) != 1:
        return {"kind": "RULE_STATUS", "summary": "一条价格规则只能指定一只 A 股，请逐只创建。"}
    if not parsed["complete"]:
        return {"kind": "RULE_STATUS", "summary": "规则草稿还缺少：" + "、".join(parsed["missing"]) + "。当前没有创建规则或委托。", "draft": parsed}
    if parsed.get("action") in {"BUY", "SELL"} and parsed.get("quantity", 0) <= 0:
        return {"kind": "RULE_STATUS", "summary": "固定股数必须为正整数。当前没有创建规则或委托。"}
    if payload.get("thread_id") is None:
        return {"kind": "RULE_STATUS", "summary": "请在同一账户的桌面或微信会话中预览并确认规则。"}
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    current_day = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    today = current_day.isoformat()
    symbol = mention["resolved"][0]["symbol"]
    rule = {key: parsed[key] for key in (
        "condition", "threshold", "action", "quantity", "max_triggers", "valid_from", "valid_until",
        "execution_limit_price", "total_budget", "add_ladder", "schedule", "filters", "condition_any",
    ) if key in parsed}
    if parsed.get("next_trading_day"):
        from aq_next.sandbox_calendar import next_trading_day
        effective_day = next_trading_day(current_day, profile_root=profile_root)
        if effective_day is None:
            return {"kind": "RULE_STATUS", "summary": "无法核实下个交易日日期（日历覆盖未知），未创建规则或委托。"}
        if tomorrow_window and effective_day != current_day + timedelta(days=1):
            return {"kind": "RULE_STATUS", "summary": "明天不是交易日，未创建提醒。若要顺延，请明确发送“下个交易日”。"}
        effective_date = effective_day.isoformat()
        if (rule.get("valid_from") not in (None, effective_date)
                or rule.get("valid_until") not in (None, effective_date)):
            return {"kind": "RULE_STATUS", "summary": "下个交易日与规则中的明确日期冲突，请只保留一种日期表述。未创建规则或委托。"}
        rule["valid_from"] = effective_date
        rule["valid_until"] = effective_date
    rule.update(symbol=symbol, valid_until=rule.get("valid_until") or today)
    rule["origin"] = {"message": message, "thread_id": payload["thread_id"], "request_id": payload.get("command_key")}
    rule.setdefault("valid_from", today)
    short_id = secrets.token_hex(4).upper()
    confirmation_text = f"确认创建规则 {short_id}"
    comparator = {"ABOVE": ">", "BELOW": "<", "AT_OR_ABOVE": "≥", "AT_OR_BELOW": "≤",
                  "CROSS_UP": "向上穿越", "CROSS_DOWN": "向下穿越"}[rule["condition"]]
    if rule.get("condition_any"):
        comparator = " 或 ".join(
            {"ABOVE": ">", "BELOW": "<", "AT_OR_ABOVE": "≥", "AT_OR_BELOW": "≤",
             "CROSS_UP": "向上穿越", "CROSS_DOWN": "向下穿越"}[item["condition"]] + f" ¥{item['threshold']}"
            for item in rule["condition_any"]
        )
    action_label = {"BUY": "买入", "SELL": "卖出", "ADD": "阶梯加仓", "ALERT": "提醒"}[rule["action"]]
    execution_note = ("触发时按规则限价或当前有效行情价提交模拟委托；跳空时可能偏离阈值，仍受总预算和沙盒风控限制。"
                      if rule["action"] in {"BUY", "SELL", "ADD"} else "触发后记录提醒，不会提交委托。")
    quantity_note = f"固定 {rule['quantity']} 股，" if "quantity" in rule else ""
    addon_notes = []
    if "execution_limit_price" in rule:
        addon_notes.append(f"限价 ¥{rule['execution_limit_price']}")
    if "total_budget" in rule:
        addon_notes.append(f"累计预算 ¥{rule['total_budget']}")
    if "add_ladder" in rule:
        addon_notes.append(f"{len(rule['add_ladder'])} 阶百分比加仓")
    if "filters" in rule:
        addon_notes.append("须同时满足技术指标条件，缺指标时保持不触发")
    if "schedule" in rule:
        effective_window = (rule.get("valid_from") or today) if (rule.get("valid_from") or today) == rule.get("valid_until") else f"{rule.get('valid_from') or today}至{rule.get('valid_until')}"
        times_label = "、".join(rule["schedule"].get("times") or [])
        addon_notes.append(f"仅在上海时区{effective_window}且到达指定交易日时刻 {times_label} 检查；错过该分钟或没有合格行情时跳过")
    retrigger_note = ("连续同侧报价不会重触发；须先回到阈值另一侧，再次越过。"
                      if rule["max_triggers"] > 1 else "")
    threshold_summary = "" if rule.get("condition_any") else f" ¥{rule['threshold']}"
    return {"kind": "RULE_CONFIRM", "summary": f"规则草稿：{symbol} {comparator}{threshold_summary}，{action_label}，{quantity_note}最多触发 {rule['max_triggers']} 次；上海时区有效至 {rule['valid_until']}，不会自动顺延。{'；'.join(addon_notes)}。{retrigger_note}{execution_note}回复“{confirmation_text}”后创建。",
            "confirmation": {"draft_id": short_id, "confirmation_text": confirmation_text,
                             "account_id": team_store.account_id, "session_id": payload["thread_id"],
                             "rule": rule}}


def _read_only_command(message, intent, *, conditional):
    if _NEGATED_ACTION.search(message) or re.search(
        r"(?:请)?(?:不要|别|暂不|先不)(?:把|将).{0,30}(?:清空|移除|删除|加入|添加|改(?:成|为|到)|设(?:为|成)|(?:开|关|暂停|恢复)(?:启|闭)?自动)",
        message,
    ):
        return True
    if conditional:
        return intent in {"ADD", "REMOVE", "TOGGLE", "CONFIG", "STRATEGY", "ORDER", "CANCEL_ORDER", "FULL_AUTO", "UNDO"}
    if _NO_ORDER.search(message):
        advice_only = re.search(r"只(?:给|要|看).{0,6}建议|只分析", message)
        if not advice_only or any(pattern.search(message) for pattern in (
            _CLEAR_WATCHLIST, _ADD, _REMOVE, _OFF, _ON, _STRATEGY_EDIT, _CANCEL_ORDER,
        )):
            return True
    return bool(intent != "TOPIC" and _ACTION_QUESTION.search(message) and (
        _PLAN_REQUEST.search(message) or _CANCEL_ORDER.search(message) or _UNDO_CMD.match(message)
        or re.search(r"巡检|轮询|监控|复盘|清空|熔断", message)
    ))


def _numeric_edits(message, fields):
    edits = {}
    for label, field in fields.items():
        match = re.search(re.escape(label) + _EDIT + rf"({_NUMBER})\s*(%|％|万)?", message)
        if match:
            value = float(match[1])
            if match[2] == "万":
                value *= 10_000
            edits.setdefault(field, value)
    return edits


def _extract_strategy_edits(message, config_edits):
    bounds = re.search(r"(?:建仓|入场)(?:区间)?" + _EDIT + rf"({_NUMBER})\s*[-~～—到至]\s*[¥￥]?\s*({_NUMBER})", message)
    edits = {} if config_edits else _numeric_edits(message, _STRATEGY_FIELDS)
    if bounds:
        edits.update(entry_low=float(bounds[1]), entry_high=float(bounds[2]))
    return edits


def _extract_watchlist_flags(message):
    flags = {}
    if re.search(r"(?:不|不要|别|先别|禁止|停止|暂停)自动(?:交易|下单|买[入]?|卖[出]?)|只观察|只看不做|只盯不买", message):
        flags["auto_trade_enabled"] = False
    elif re.search(r"(?:开启|打开|启用|恢复)自动(?:交易|下单)", message):
        flags["auto_trade_enabled"] = True
    if re.search(r"(?:不|不要|别|先别|停止|暂停|关闭|关掉)(?:自动)?(?:盯盘|监控)", message):
        flags["monitor_enabled"] = False
    elif re.search(r"(?:开启|打开|启用|恢复)(?:自动)?(?:盯盘|监控)", message):
        flags["monitor_enabled"] = True
    return flags


def _intent(message, force_team):
    query = bool(_STATUS.search(message))
    if _CANCEL_ORDER.search(message):
        return "CANCEL_ORDER", {}
    if _UNDO_CMD.match(message.strip()):
        return "UNDO", {}
    if _FULL_AUTO.search(message):
        if _OFF.search(message) or re.search(r"(?:不要|别|无需|不用|不必).{0,4}(?:开[启始])?.{0,4}全自动", message):
            return "CONFIG", {"execution_mode": "SEMI_AUTO"}
        if _ON.search(message) or re.search(r"全自动(?:交易|下单)|FULL[\s_-]*AUTO", message, re.I):
            if not query:
                return "FULL_AUTO", {}
    if re.search(r"浮亏|浮盈|还没建策|没有策略|未建策|没建策略|没做策略", message) and _PLAN_REQUEST.search(message):
        return "SINGLE", {}
    if _CLEAR_WATCHLIST.search(message) or _CLEAR_WATCHLIST_COMMAND.fullmatch(message):
        return "REMOVE", {"clear_all": True}
    # Natural disable of per-stock auto-trade / monitor must NOT be swallowed as generic negative chat
    watch_flags = _extract_watchlist_flags(message)
    if watch_flags.get("auto_trade_enabled") is False and not _ADD.search(message) and not _REMOVE.search(message):
        return "TOGGLE", watch_flags
    if watch_flags.get("monitor_enabled") is False and not _ADD.search(message) and not _REMOVE.search(message):
        return "TOGGLE", watch_flags
    if _START_STOCK_MONITOR.fullmatch(message.strip(" ，,。")):
        return "TOGGLE", {"monitor_enabled": True}
    negative = re.search(r"(?:不要|不用|无需|别|不必)\s*(?:帮我|给我|直接)?\s*(?:下单|买[入]?|卖[出]?|分析|建策|关注|添加|移除|删除)", message)
    if (negative or _NO_ORDER.search(message)) and not (_ADD.search(message) and _NO_RESEARCH.search(message)):
        if _NO_ORDER.search(message) and re.search(r"只(?:给|要|看).{0,6}建议|只分析", message):
            return "SINGLE", {}
        return ("STATUS", {}) if _STATUS_TARGET.search(message) and query else ("SINGLE", {})
    if _INVENTORY_QUERY.fullmatch(message):
        return "STATUS", {}
    if _TOPIC.search(message) or _TOPIC_RECOMMENDATION.search(message):
        return "TOPIC", {}
    if _ACCOUNT_CHECK.search(message) and not _ORDER.search(message):
        return "STATUS", {}
    if _REMOVE.search(message):
        return "REMOVE", {}
    if _ADD.search(message) and (not query or _RESEARCH.search(message) or re.search(r"帮我|请|添加|加入|关注|盯一下", message)):
        return "ADD", watch_flags
    # Style & custom guidance updates
    for pat, style_id in _STRATEGY_STYLE_PATTERNS:
        if pat.search(message):
            return "CONFIG", {"strategy_style": style_id}
    if re.search(r"(?:交易|操作|风控)?纪律|补充规则|记住规则|以后(?:都)?(?:别|不要|只做|坚持)", message) and not query:
        gm = _GUIDANCE_EDIT.search(message)
        if gm and len(gm.group(1).strip()) >= 4:
            return "CONFIG", {"custom_guidance": gm.group(1).strip()[:500]}
    config = _numeric_edits(message, _CONFIG_FIELDS)
    seconds = re.search(r"(?:巡检|轮询)间隔" + _EDIT + r"(\d+)\s*秒", message)
    if seconds and "poll_interval_minutes" in config:
        config.pop("poll_interval_minutes")
        config["poll_interval_seconds"] = int(seconds[1])
    if config and (_STRATEGY_EDIT.search(message) or not query):
        return "CONFIG", config
    if _ON.search(message) or _OFF.search(message):
        enabled = not bool(_OFF.search(message))
        for marker, field in (
            (r"盘后(?:自动)?复盘", "eod_review_enabled"),
            (r"止损.{0,5}止盈直出|硬止损直出|硬止盈直出", "direct_stop_take_exit"),
            (r"交易时段门禁", "trading_hours_only"),
        ):
            if re.search(marker, message):
                return "CONFIG", {field: enabled}
        if re.search(r"策略", message) and not _RESEARCH.search(message):
            return "STRATEGY", {"status": "ACTIVE" if enabled else "PAUSED"}
        if re.search(r"自动(?:交易|下单)", message):
            return "TOGGLE", {"auto_trade_enabled": enabled}
        if _MONITOR.search(message):
            return "TOGGLE", {"monitor_enabled": enabled}
    strat_edits = _extract_strategy_edits(message, config)
    if (_STRATEGY_EDIT.search(message) or "entry_low" in strat_edits) and strat_edits:
        return "STRATEGY", strat_edits
    explicit_order = re.search(r"下单|立即[买卖]|直接[买卖]|清仓|减半仓|半仓|[买卖](?:入|出|一点|点)?\s*\d+\s*(?:股|手|元|万|块)|拿\d+(?:\.\d+)?[万元块]?.*买", message)
    amount_order = bool("买" in message and _ORDER_AMOUNT.search(message))
    if (_ORDER.search(message) or amount_order) and (explicit_order or amount_order or not _RESEARCH.search(message)):
        if not re.search(r"(?:是否|能否|建议|如何|为何|为什么).{0,6}(?:买入|卖出|下单|清仓|减仓|加仓)", message):
            return "ORDER", {}
    if query and _STATUS_TARGET.search(message) and not re.search(r"分析|研判|研究|建议|建策|制定|复盘|体检", message):
        return "STATUS", {}
    if force_team or _RESEARCH.search(message):
        return "TEAM", {}
    return "SINGLE", {}


def _json_object(content):
    value = str(content or "").strip()
    try:
        start = value.index("{")
        parsed, _ = json.JSONDecoder().raw_decode(value[start:])
    except (ValueError, TypeError):
        return {}
    return parsed


def _model_reply(role, system, prompt, *, payload, runtime, override=None, team_store=None):
    model = str((override or {}).get("model") or payload.get("model") or "")
    service = str((override or {}).get("service_id") or payload.get("service_id") or "")
    effort = str(payload.get("reasoning_effort") or "").strip() or None
    invoker = runtime["llm_invoker"]
    if invoker is not None:
        result = invoker(role, system, prompt, model, service, effort)
    else:
        if runtime["settings_store"] is None or runtime["profile_root"] is None:
            raise LocalSandboxError("SANDBOX_RESEARCH_MODEL_UNAVAILABLE", "尚未配置可用于此请求的模型。")
        config, api_key, option = _resolve_model_route(
            runtime["settings_store"], requested_service=str(payload.get("service_id") or ""),
            requested_model=str(payload.get("model") or ""), role_override=override,
        )
        grant = runtime.get("thread_context") or payload
        if team_store is not None:
            grant = _role_grant(team_store, runtime["settings_store"], option, grant)
        instructions, history = _sandbox_thread_model_context(runtime.get("thread_context"), option)
        system = "\n".join(filter(None, (system, instructions)))
        result = _invoke_sandbox_model(
            profile_root=runtime["profile_root"], profile_lease=runtime["profile_lease"],
            settings_store=runtime["settings_store"], config=config, api_key=api_key,
            option_row=option, model_grant=grant, messages=[{"role": "system", "content": system}, *history, {"role": "user", "content": prompt}],
            command_key=f"{role}-{secrets.token_hex(8)}", context_tokens=_sandbox_context_budget(payload),
            **_sandbox_reasoning_selection(payload, option, override),
        )
    content = str(result.get("content") or "").strip()
    if result.get("status") == "FAILED" or not content:
        raise LocalSandboxError("SANDBOX_ROLE_FAILED", str(result.get("error") or "模型返回空正文。")[:240])
    return {**result, "content": content}


def _confirmed_payload(payload):
    return {
        key: payload[key] for key in (
            "message", "route_mode", "mode", "force_team", "build_strategy", "symbols", *_MODEL_FIELDS, *_CONTEXT_FIELDS,
        ) if key in payload
    }


def _selected_symbols(payload):
    raw = payload.get("selected_symbols")
    if raw is None:
        return None
    if not isinstance(raw, list) or not 1 <= len(raw) <= 12 or any(not isinstance(item, str) for item in raw):
        raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "请选择候选卡中的标的。")
    return set(raw)


def _topic_query(message):
    count = re.search(r"(\d+|[一二两三四五六七八九十])\s*只", message)
    numbers = dict(zip("一二两三四五六七八九十", (1, 2, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
    limit = min(8, max(1, numbers.get(count[1], int(count[1]) if count[1].isdigit() else 8))) if count else 8
    keyword = re.sub(r"^(?:请|帮我)?(?:推荐|找出?|筛选|挑选|查找)(?:\s*(?:\d+|[一二两三四五六七八九十几]+)\s*[只家]|\s*一些)?\s*", "", message)
    keyword = re.split(r"相关|行业|板块|概念|主题|A股|股票|上市公司|标的|选股|龙头|关注", keyword, maxsplit=1)[0].strip(" ，。？?的")
    return keyword, limit


def _topic_prices(candidates, sandbox, runtime):
    if not candidates or (runtime["quote_fetcher"] is None and not runtime["allow_network_quotes"]):
        return
    pool = ThreadPoolExecutor(max_workers=min(len(candidates), 3))
    pending = {
        pool.submit(fetch_market_context, row["symbol"], sandbox_snapshot=sandbox,
                    quote_fetcher=runtime["quote_fetcher"], allow_network=runtime["allow_network_quotes"]): row
        for row in candidates
    }
    done, _ = wait(pending, timeout=4)
    pool.shutdown(wait=False, cancel_futures=True)
    for future in done:
        try:
            quote = future.result()
            if quote.get("last_price") is not None:
                pending[future].update(last_price=quote["last_price"], quote_source=quote.get("source"))
        except Exception:
            continue


def _consult_candidates(resolver, message, payload, runtime, sandbox_store, *, research_scope=(),
                        team_store=None, channel="desktop"):
    selected = _selected_symbols(payload)
    keyword, limit = _topic_query(message)
    reason = ""
    if selected is None:
        rows = []
        try:
            scope_note = ""
            if research_scope:
                scope_note = "\n当前获准用于研究的证券范围：" + "、".join(
                    f"{item['name']}（{item['symbol']}）" for item in research_scope
                )
            response = _model_reply(
                "topic_research",
                "你是 A 股主题研究员。给出最多 8 个与用户主题相关的实际沪深北上市公司。"
                "只输出 JSON：{\"candidates\":[{\"symbol\":\"代码.交易所\",\"name\":\"证券简称\",\"reason\":\"与主题关系\"}]}。",
                f"{message}{scope_note}\n返回最多 {limit} 只。", payload=payload, runtime=runtime,
            )
            rows = _json_object(response["content"]).get("candidates", [])
            if not isinstance(rows, list) or not rows:
                reason = "主题模型未返回可核验的候选。"
        except Exception as exc:
            reason = "暂时无法获取更多主题候选，先查看本地可核对的结果。"
        local = resolver.search_by_keyword(keyword, limit=limit) if keyword else []
        rows = local + (rows[:20] if isinstance(rows, list) else [])
    else:
        rows = payload.get("topic_candidates")
        if not isinstance(rows, list):
            raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "请从主题候选卡选择证券。")
    verified = {}
    for row in rows[:32]:
        if not isinstance(row, Mapping):
            continue
        raw_code, name = row.get("symbol"), row.get("name")
        if not isinstance(raw_code, str) or not isinstance(name, str) or not name.strip():
            continue
        by_code = resolver.resolve_query(raw_code).get("match")
        by_name = resolver.resolve_query(name).get("match")
        if by_code and by_name and by_code["symbol"] == by_name["symbol"]:
            verified.setdefault(by_code["symbol"], {**by_code, "reason": str(row.get("reason") or "")[:200]})
        if len(verified) == limit:
            break
    if selected is not None:
        if selected - verified.keys():
            raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "所选主题标的与目录核验结果不符。")
        return [row for code, row in verified.items() if code in selected]
    candidates = list(verified.values())
    if not _TOPIC_WATCHLIST.search(message) and (not research_scope or _TOPIC_RECOMMENDATION.search(message)):
        from aq_next.market_terminal import MarketTerminal

        terminal = runtime.get("market_terminal")
        if terminal is None and runtime.get("allow_network_quotes"):
            terminal = MarketTerminal()
        ranked = []
        if candidates:
            with ThreadPoolExecutor(max_workers=min(3, len(candidates))) as pool:
                ranked = list(pool.map(
                    lambda item: {**item, **research_market_snapshot(
                        item, terminal=terminal, quote_fetcher=runtime.get("quote_fetcher"), include_intraday=True,
                    )}, candidates,
                ))
            def rank(row):
                slope = row["ma20_slope_pct"]
                qualified = slope is not None and row["freshness"]["freshness_status"] == "FRESH"
                return (qualified, slope if qualified else 0, row["bar_count"])

            ranked.sort(key=rank, reverse=True)
        ranked = ranked[:min(5, max(3, limit))]
        items = [{"symbol": row["symbol"], "name": row["name"]} for row in ranked]
        if items and team_store is not None:
            team_store.record_listed_items(items, channel=channel)
        if ranked:
            intro = "主题量化评估，按已核验日线的 MA20 斜率排序，行情缺失或时效不足的标的列在末尾。"
            lines = [f"{index}. {format_research_market(row)}" + (f"｜{row['reason']}" if row["reason"] else "")
                     for index, row in enumerate(ranked, 1)]
            summary = "\n".join([intro, *lines])
        else:
            summary = "未找到通过 A 股目录核验的主题候选。"
        if reason:
            summary += "\n" + reason
        return {"kind": "TOPIC_SCREEN", "summary": summary, "read_only": True, "candidates": ranked,
                "last_listed_items": items, "working_memory": {"active_symbols": items}}
    _topic_prices(candidates, sandbox_store.status(), runtime)
    summary = "选择要加入自选的主题候选。" if candidates else "未找到通过 A 股目录核验的主题候选。"
    if reason:
        summary = f"{reason} {summary}"
    return {
        "kind": "CANDIDATE_CONFIRM", "summary": summary, "candidates": candidates, "selection_mode": "multiple",
        "topic": True, "confirmation": {**_confirmed_payload(payload), "topic_candidates": candidates},
    }


def _ambiguity_result(mentions, payload, resolved):
    candidates = [
        {**row, "query": group["query"]}
        for group in mentions["ambiguous"] for row in group["candidates"][:5]
    ]
    selected = _selected_symbols(payload)
    if selected is None:
        return {
            "kind": "CANDIDATE_CONFIRM", "summary": "识别到多个匹配，请为每个简称选择一只股票。",
            "candidates": candidates, "selection_mode": "single" if len(mentions["ambiguous"]) == 1 else "multiple",
            "confirmation": _confirmed_payload(payload),
        }
    if selected - {row["symbol"] for row in candidates}:
        raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "所选标的超出本次歧义候选。")
    for group in mentions["ambiguous"]:
        matched = [row for row in group["candidates"][:5] if row["symbol"] in selected]
        if len(matched) != 1:
            raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "每个歧义简称须恰选一只股票。")
        resolved[matched[0]["symbol"]] = matched[0]
    return None


def _research_subject_text(message):
    message = _TEAM_LIST_INTRO.sub("", message)
    message = _RESEARCH_CONTEXT_INTRO.sub("", message)
    message = _RESEARCH_CONTEXT.sub(" ", message)
    return _PREVIOUS_RESEARCH.sub("当前标的", _CHART_REFERENCE.sub("当前标的", message))


def _recent_research_items(team_store, resolver):
    runs = team_store.status().get("recent_runs") or []
    previous = next((run for run in reversed(runs)
                     if run.get("trigger") == "USER_CHAT" and not run.get("portfolio_run_id")), {})
    symbols = [stock["symbol"] for stock in previous.get("stocks", [])] or [previous.get("symbol")]
    return [match for symbol in symbols if symbol
            if (match := resolver.resolve_query(symbol, allow_unverified_code=True).get("match"))]


def _session_working_memory(context):
    context = context or {}
    return context.get("working_memory") or (context.get("unified_memory") or {}).get("working_memory") or {}


def _recent_order_reply(sandbox_store, thread_context):
    refs = _session_working_memory(thread_context).get("recent_order_refs") or ()
    if not refs:
        return {"kind": "STATUS", "read_only": True, "summary": "当前会话没有可核对的最近委托，请提供委托编号。"}
    order_id = refs[0]["order_id"]
    receipt = sandbox_store.order_receipt(order_id)
    if receipt is None:
        return {"kind": "STATUS", "read_only": True, "order_id": order_id,
                "summary": f"当前沙盒账本没有委托 {order_id}，请核对委托编号。"}
    order = project_sandbox_order(receipt["order"])
    state = order["display_state"]
    label = {"PENDING": "待成交", "PARTIAL_FILLED": "部分成交", "FILLED": "已全部成交",
             "CANCELLED": "已撤销", "PARTIAL_CANCELLED": "部分成交后已撤销",
             "REJECTED": "已拒绝", "EXPIRED": "已过期"}.get(state, state)
    filled = order.get("filled_quantity", 0)
    remaining = order["remaining_quantity"]
    from aq_next.sandbox_chat_actions import action_reply

    symbol = order["symbol"]
    name = next((row["name"] for row in _session_working_memory(thread_context).get("active_symbols") or ()
                 if row["symbol"] == symbol), None)
    name = name or AshareSymbolResolver(sandbox_store.profile_root, allow_network=False).lookup_name(symbol) or symbol
    reply = action_reply(receipt, targets=[{"symbol": symbol, "name": name}], action="order_status")
    return {**reply, "kind": "STATUS", "read_only": True, "status": state, "order_id": order_id, "order": order,
            "filled_quantity": filled, "remaining_quantity": remaining,
            "summary": f"{reply['summary']}\n当前{label}，已成交 {filled} 股，剩余 {remaining} 股。"}


def _research_reference_items(message, payload, thread_context, team_store, resolver):
    multiple = _MULTIPLE_STOCK_REFERENCE.search(message)
    if not (multiple or _SINGLE_STOCK_REFERENCE.search(message)):
        return None
    subject = _SINGLE_STOCK_REFERENCE.sub(" ", _MULTIPLE_STOCK_REFERENCE.sub(" ", message))
    if (not (_RESEARCH.search(subject) or re.search(r"策略|怎么操作|操作建议", subject))
            or _intent(subject.strip(), False)[0] not in {"TEAM", "SINGLE", "STATUS"}
            or _NO_RESEARCH.search(message) or _UNTRUSTED_INSTRUCTION.search(message)
            or unsafe_reason(subject) not in {None, "QUESTION"}):
        return None
    mentions = resolver.extract_mentions_from_text(_research_subject_text(
        re.sub(r"(?=怎么操作|如何操作|有没有什么推荐|有何策略)", " ", subject),
    ))
    if mentions["ambiguous"] or mentions["unresolved"]:
        return None
    context = thread_context or {}
    memory = _session_working_memory(context)
    dispatch = context.get("dispatch_context") or {}
    previous = context.get("previous_sandbox_result") or {}
    hint = payload.get("market_hint")
    candidates = (mentions["resolved"] or memory.get("active_symbols")
                  or dispatch.get("last_listed_items") or context.get("last_listed_items")
                  or previous.get("last_listed_items") or previous.get("watchlist_reference"))
    shared = team_store.get_shared_context() if not candidates else {}
    candidates = candidates or shared.get("last_listed_items")
    if not candidates and not multiple:
        symbol = shared.get("last_symbol") or (hint.get("symbol") if isinstance(hint, Mapping) else None)
        symbol = symbol or memory.get("focused_symbol") or dispatch.get("active_chart_symbol") or payload.get("symbol")
        candidates = [{"symbol": symbol}]
    items = {}
    for row in candidates or ():
        if symbol := normalize_ashare_code_or_symbol(row.get("symbol")):
            items.setdefault(symbol, {"symbol": symbol, "name": row.get("name") or symbol})
    result = list(items.values())
    if multiple:
        if len(result) < 2 or (multiple["count"] == "两" and len(result) != 2):
            return []
        return result
    return result if mentions["resolved"] else result[:1]


def _target_from_action(resolver, message, intent):
    if intent == "REMOVE":
        action = r"移出|移除|删除|删掉|剔除|取消关注"
    elif intent == "ORDER":
        action = r"(?:的)?(?:持仓|持股|仓位)?\s*(?:再)?(?:追加|加仓|补仓|增持|建仓|减仓|减持|调仓)|买入|卖出|清仓|买|卖"
    elif intent == "TEAM":
        action = r"深度分析|分析|研判|研究|对比|制定(?:策略)?|建策"
    elif intent == "ADD":
        action = r"加(?:入|进)?自选|添加|加入|关注|纳入"
    elif intent == "TOGGLE":
        action = r"只观察|不自动交易|不自动下单|启用|开[启始]|关闭|暂停|停止|禁用|恢复|自动盯盘|自动交易|监控"
    else:
        return None
    fragments = re.split(action, message, maxsplit=1)
    if len(fragments) < 2:
        return None
    unresolved = None
    for text in reversed(fragments):
        text = re.sub(r"^(?:请|帮我|给我|直接|立即|把|将|为|对|从自选(?:股)?中|自选(?:股)?中的)+", "", text.strip())
        text = re.split(r"\s+\d|[，,。！？!；;]|(?:\d+)\s*(?:股|手)|[¥￥@]|限价|从(?:我的)?自选|为(?:我的)?自选(?:股)?|的?(?:自选股|持仓|策略卡)|关注$", text, maxsplit=1)[0]
        text = re.sub(r"(?:帮我|给我|下单|股票|股票代码)$", "", text.strip()).strip(" ：:？?")
        if len(text) >= 2:
            result = resolver.resolve_query(text)
            if result["status"] != "UNRESOLVED":
                return result
            unresolved = unresolved or result
    return unresolved


def _strategy_receipt(team_store, items, patch):
    if isinstance(items, Mapping):
        items = [items]
    if len(items) == 1:
        item = items[0]
        result = team_store.upsert_symbol_strategy(item["symbol"], patch, record_receipt=True)
        receipt = result.get("receipt") or {}
        return {
            **receipt, "kind": "ACTION_RECEIPT", "action_kind": receipt.get("kind"), "receipt_id": receipt.get("receipt_id"),
            "undoable": bool(receipt.get("receipt_id")), "followups": [],
            "summary": f"已保存 {item['name']}（{item['symbol']}）策略卡。",
            "strategy": result["strategy"], "multi_agent": team_store.status(),
        }
    # Batch multi-stock strategy update with a single atomic undoable receipt
    from aq_next.sandbox_chat_actions import _new_receipt
    with team_store._lock:
        state = team_store._load_unlocked()
        prior = {}
        updated = []
        for item in items:
            sym = item["symbol"]
            prior[sym] = dict(state["symbol_strategies"][sym]) if sym in state["symbol_strategies"] else None
            card = team_store._strategy_card_unlocked(state, sym, patch, "USER_CHAT")
            state["symbol_strategies"][sym] = card
            updated.append(f"{item.get('name') or sym}（{sym}）")
        syms = [item["symbol"] for item in items]
        summary = f"已批量更新 {len(updated)} 张策略卡：{'、'.join(updated[:5])}{'等' if len(updated) > 5 else ''}。"
        rec = _new_receipt(state, "STRATEGY_UPDATED", summary, syms)
        rec["undo_snapshot"] = {"symbol_strategies": {sym: {"before": prior[sym], "after": state["symbol_strategies"][sym]} for sym in syms}}
        state["version"] = int(state.get("version", 1)) + 1
        team_store._append_activity_unlocked(state, "STRATEGY_UPDATED", summary)
        team_store._save_unlocked(state)
        pub = team_store._public_receipt(rec)
    return {
        **pub, "kind": "ACTION_RECEIPT", "action_kind": pub.get("kind"), "receipt_id": pub.get("receipt_id"),
        "undoable": True, "followups": [], "summary": summary, "multi_agent": team_store.status(),
    }


_ORDER_AMOUNT = re.compile(r"(?:拿|用|买|买入|建仓|投入|试探)\s*(?:约|大概)?\s*[¥￥]?\s*(" + _NUMBER + r")\s*(万(?:元|块)?|元|块)")
_ORDER_PRICE_PREFIX = r"(?:(?:以|按)\s*)?(?:限价(?:为|是)?|每股|价格(?:为|是)?)|以|按|[¥￥@]"
_ORDER_PRICE = re.compile(rf"(?:{_ORDER_PRICE_PREFIX})\s*[¥￥]?\s*({_NUMBER})(?:\s*元(?:/股)?)?|({_NUMBER})\s*元(?:/股)?")


def _cancel_order_confirmation(message, resolver, sandbox_store):
    sandbox = sandbox_store.status()
    orders = sandbox["orders"]
    if re.search(r"未提交|待确认", message):
        return {"kind": "STATUS", "summary": "请在对应确认卡取消尚未提交的模拟委托。"}
    order_ids = {match.group().upper() for match in _ORDER_ID.finditer(message)}
    if order_ids:
        targets = [receipt["order"] for order_id in sorted(order_ids)
                   if (receipt := sandbox_store.order_receipt(order_id)) is not None]
        if len(targets) != len(order_ids):
            return {"kind": "STATUS", "summary": "未找到所指定的全部沙盒委托，请核对委托编号。"}
    else:
        if sandbox["pending_order_count"] > sum(row["state"] == "PENDING" for row in orders):
            recent = {row["order_id"] for row in orders}
            orders = [row for row in sandbox_store.pending_orders() if row["order_id"] not in recent] + orders
        subject = re.sub(
            rf"{_CANCEL_VERB}|挂单|买单|卖单|委托|订单|全部|所有|都撤|都|最新|最近|最后|未成交|"
            r"刚才|刚刚|当前|上一笔|这笔|那笔|一笔|沙盒|模拟|请|帮我|给我|把|将|的",
            " ", message,
        ).strip(" ，,。！! ")
        if subject:
            mentions = resolver.extract_mentions_from_text(subject)
            items = mentions["resolved"]
            if mentions["ambiguous"] or mentions["unresolved"] or not items:
                return {"kind": "STATUS", "summary": "请提供可识别的证券简称、代码或沙盒委托编号。"}
            symbols = {item["symbol"] for item in items}
            targets = [row for row in orders if row["symbol"] in symbols]
        else:
            targets = orders
        sides = {side for word, side in (("买单", "BUY"), ("卖单", "SELL")) if word in message}
        if sides:
            targets = [row for row in targets if row["side"] in sides]
        if re.search(r"最新|最近(?:一笔)?|最后|上一笔", message) and targets:
            targets = targets[-1:]
    pending = [row for row in targets if row["state"] == "PENDING"]
    finished = [row for row in targets if row["state"] == "FILLED"]
    if order_ids and len(pending) != len(targets):
        return {"kind": "STATUS", "summary": "所指定的委托包含已成交或已撤销的记录。请仅指定待成交挂单的编号。"}
    if not pending:
        summary = "匹配的委托已成交，撤单只适用于待成交挂单。" if finished else "没有匹配的待成交沙盒挂单。"
        return {"kind": "STATUS", "summary": summary}
    if len(pending) > 1 and not order_ids and not _SCOPE_ALL.search(message):
        numbers = "、".join(row["order_id"] for row in pending)
        return {"kind": "STATUS", "summary": f"有 {len(pending)} 笔匹配挂单，请指定委托编号或明确撤销全部：{numbers}。"}
    return {
        "kind": "ACTION_CONFIRM", "action": "cancel_orders", "orders": pending,
        "summary": f"确认撤销 {len(pending)} 笔待成交的沙盒挂单。",
    }


def _implicit_order_target(message):
    stripped = _ORDER_PRICE.sub("", _ORDER_AMOUNT.sub("", message))
    stripped = re.sub(r"\d+\s*(?:股|手)|帮我|请|给我|试探|直接|立即|限价|下单|清仓|减半仓|加仓|减仓|半仓|一半|买入|卖出|买|卖|当前(?:这|的)?(?:只|票|标的)|这[只票股]|(?:^|[^\w])它(?=\W|$)", "", stripped)
    return not stripped.strip(" ，,。:：？?！!")


def _floor_shares(quantity, rule, side):
    minimum = rule.buy_minimum if side == "BUY" else rule.sell_minimum
    return 0 if quantity < minimum else quantity - (quantity - minimum) % rule.buy_step


def _batch_quantities(items, quantity, snapshot, side, total):
    rules = [quantity_rule_for(item["symbol"], snapshot["sandbox_day"], sandbox=True) for item in items]
    positions = {row["symbol"]: row["available_quantity"] for row in snapshot["positions"]}
    available = [positions.get(item["symbol"], 0) for item in items]
    if total and side == "SELL" and quantity == sum(available) and all(available):
        return available
    quantities = [quantity] * len(items)
    if total:
        quantities = [rule.buy_minimum if side == "BUY" else rule.sell_minimum for rule in rules]
        remaining = quantity - sum(quantities)
        for index in sorted(range(len(items)), key=lambda index: -rules[index].buy_step):
            step = rules[index].buy_step
            room = max(0, quantity // len(items) - quantities[index])
            if side == "SELL":
                room = min(room, available[index] - quantities[index])
            increase = max(0, min(remaining, room) // step * step)
            quantities[index] += increase
            remaining -= increase
        for index in sorted(range(len(items)), key=lambda index: -rules[index].buy_step):
            step = rules[index].buy_step
            room = remaining if side == "BUY" else min(remaining, available[index] - quantities[index])
            increase = max(0, room // step * step)
            if remaining < step * len(items):
                increase = min(step, increase)
            quantities[index] += increase
            remaining -= increase
        if remaining:
            return None
    for shares, rule, free in zip(quantities, rules, available):
        if not shares or side == "SELL" and shares > free:
            return None
        if side == "SELL" and shares == free:
            continue
        if _floor_shares(shares, rule, side) != shares:
            return None
    return quantities


def _buyable_shares(budget, price, symbol, day, *, rule=None):
    maximum = int(budget / price)
    if rule is not None:
        maximum = min(rule.maximum, maximum)
    else:
        rule = quantity_rule_for(symbol, day, sandbox=True)
    quantity = _floor_shares(maximum, rule, "BUY")
    while quantity >= rule.buy_minimum:
        if _buy_reserve(price, quantity, symbol=symbol, target_date=day) <= budget:
            return quantity
        quantity -= rule.buy_step
    return 0


def _target_direction(message, item, model_side):
    # The model does not know current balances. Only an explicitly neutral target may reverse its side.
    clauses = re.split(r"[，,；;。]|然后|同时", message)
    clause = next((part for part in clauses if item["symbol"][:6] in part
                   or item.get("name") and item["name"] in part), message)
    direction_words = clause.replace("卖一价", "").replace("买一价", "")
    buy = re.search(_BUY_ORDER_VERB, direction_words)
    sell = re.search(_SELL_ORDER_VERB, direction_words)
    if buy and not sell:
        return "BUY"
    if sell and not buy:
        return "SELL"
    if re.search(r"调(?:仓)?(?:到|至)|目标(?:市值|仓位|权重|持仓)", clause):
        return "either"
    return model_side


def _sized_order(message, item, params, sandbox_store, request, quote_fetcher, allow_network_quotes):
    """Translate one grounded portfolio instruction into a preview against current ledger state."""
    symbol = item["symbol"]
    name = item.get("name") or symbol
    snapshot = sandbox_store.status()
    position = next((row for row in snapshot["positions"] if row["symbol"] == symbol), {})
    held = int(position.get("quantity", 0))
    available = int(position.get("available_quantity", 0))
    cash = _decimal(snapshot["available_cash"])
    hint = request.get("market_hint")
    market = fetch_market_context(
        symbol, sandbox_snapshot=snapshot, market_hint=hint if isinstance(hint, Mapping) and hint.get("symbol") == symbol else None,
        quote_fetcher=quote_fetcher, allow_network=allow_network_quotes,
    )
    mark = _decimal(market.get("last_price"))
    ref = mark
    if "卖一价" in message or "买一价" in message:
        book = market.get("execution_quote")
        level = (book.ask if "卖一价" in message else book.bid) if book and book.symbol == symbol else None
        if not level:
            return {"kind": "STATUS", "summary": f"{name}暂无所指档位的盘口报价，请填写限价。"}
        ref = level.price
    if params.get("price_mode") == "limit" and not params.get("limit_price"):
        return {"kind": "STATUS", "summary": f"请补充{name}的每股限价。"}
    price = _decimal(params.get("limit_price")) or ref
    if not price:
        if "quantity" in params:
            draft = {"symbol": symbol, "side": params["side"].upper(), "quantity": params["quantity"],
                     "limit_price": None, "reference_price": None, "quote_source": "NO_REFERENCE"}
            return {"kind": "ACTION_CONFIRM", "action": "order", "order": draft, "symbol_name": name,
                    "summary": f"{name}（{symbol}）{params['quantity']} 股委托草稿，暂无参考报价，请填写每股限价后确认。"}
        return {"kind": "STATUS", "summary": f"{name}（{symbol}）暂无参考报价，请填写每股限价。"}
    side = params["side"].upper()
    budget = None
    note = ""
    quantity = params.get("quantity")
    target = next((key for key in ("target_quantity", "target_amount", "target_fraction") if key in params), None)
    if target:
        if snapshot["pending_order_count"] and any(row["symbol"] == symbol for row in sandbox_store.pending_orders()):
            return {"kind": "STATUS", "summary": f"{name}已有在途委托，请待成交或撤单后再调整目标，避免重复调仓。"}
        if target == "target_quantity":
            desired = params[target]
            delta = desired - held
            note = f"当前持仓 {held} 股，目标 {desired} 股"
        else:
            if not mark and held and params[target] != 0:
                return {"kind": "STATUS", "summary": f"计算{name}的当前市值需要参考行情，请更新报价。"}
            current_value = held * (mark or price)
            value = _decimal(params[target])
            desired = value if target == "target_amount" else value * _decimal(snapshot["total_equity"])
            delta = desired - current_value
            goal = f"目标市值 ¥{desired:.2f}" if target == "target_amount" else f"目标仓位 {value * 100:g}%（¥{desired:.2f}）"
            note = f"当前持仓 {held} 股，市值 ¥{current_value:.2f}，{goal}"
        if not delta:
            return {"kind": "STATUS", "sizing_status": "AT_TARGET",
                    "summary": f"{name}（{symbol}）{note}，已达到目标，无需下单。"}
        required_side = "BUY" if delta > 0 else "SELL"
        # A neutral target can cross in either direction. Explicit increases/decreases never reverse.
        direction = params.get("target_direction") or _target_direction(message, item, side)
        if direction != "either" and required_side != direction:
            relation = "超过" if delta < 0 else "低于"
            return {"kind": "STATUS", "summary": f"{name}（{symbol}）{note}；当前已{relation}目标，无需反向委托。"}
        side = required_side
        if params.get("rebalance_side", side) != side:
            return {"kind": "STATUS", "summary": f"{name}持仓或行情已经变化，调仓方向已改变，请重新核对目标。"}
        if target == "target_quantity":
            quantity = abs(delta)
        elif side == "BUY":
            budget = min(cash, delta)
        else:
            quantity = held if desired == 0 else int(-delta / (mark or price))
    elif "amount" in params:
        if side == "BUY":
            budget = min(cash, _decimal(params["amount"]))
        else:
            quantity = int(_decimal(params["amount"]) / price)
    elif "fraction" in params:
        fraction = _decimal(params["fraction"])
        if side == "BUY":
            budget = cash * fraction
        else:
            quantity = int(available * fraction)
    if budget is not None:
        budget = budget.quantize(Decimal("0.01"), rounding=ROUND_DOWN)
        quantity = _buyable_shares(budget, price, symbol, snapshot["sandbox_day"])
    elif side == "SELL" and "quantity" not in params:
        quantity = min(quantity, available)
        if quantity != available:
            quantity = _floor_shares(quantity, quantity_rule_for(symbol, snapshot["sandbox_day"], sandbox=True), side)
    elif side == "BUY":
        rounded = _floor_shares(quantity, quantity_rule_for(symbol, snapshot["sandbox_day"], sandbox=True), side)
        if quantity != rounded and not note:
            note = f"请求买入 {quantity} 股，按整手向下取整"
        quantity = rounded
    if not quantity:
        reason = (f"可卖 {available} 股，已有挂单冻结、T+1 或整手限制" if side == "SELL"
                  else "可用资金扣除预计费用后，或目标差额，不足一手")
        return {"kind": "STATUS", "summary": f"{name}（{symbol}）{note}。{reason}，未创建委托。"}
    limit_text = format(price.normalize(), "f") if params.get("limit_price") else str(price)
    order = {"symbol": symbol, "side": side, "quantity": quantity, "limit_price": limit_text,
             "reference_price": str(ref or price), "quote_source": market.get("source") if ref else "USER_LIMIT_PRICE"}
    if budget is not None:
        order["allocation_budget"] = f"{budget:.2f}"
    try:
        sandbox_store.preview_order(order)
    except LocalSandboxError as exc:
        return {"kind": "STATUS", "summary": f"{name}委托预检未通过：{exc}", "dispatch_reject_reason": exc.code}
    side_text = "买入" if side == "BUY" else "卖出"
    if note:
        direction_text = "追加买入" if side == "BUY" else "减仓卖出"
        note += f"，拟{direction_text} {quantity} 股。"
    summary = f"{note}确认{side_text} {name}（{symbol}），模拟限价 ¥{limit_text}/股，{quantity} 股。"
    if budget is not None:
        summary += f" 本笔预算 ¥{budget:.2f}，含预计买入费用。"
    return {"kind": "ACTION_CONFIRM", "action": "order", "order": order, "symbol_name": name,
            "sizing_note": note, "summary": summary}


def _order_confirmation(
    message, item, sandbox_store, request, quote_fetcher, allow_network_quotes, *,
    allocation_budget=None, allocation_pct=None, allocation_total_budget=None, single_order_budget=None,
    target_note="",
):
    symbol = item["symbol"]
    target_spec = _target_position_quantity(message)
    if target_spec is not None and not target_note:
        qty, direction = target_spec
        params = {"target_quantity": qty, "side": "sell" if direction == "target_down" else "buy",
                  "target_direction": {"target_down": "SELL", "target_up": "BUY", "target_any": "either"}[direction]}
        limit = _ORDER_PRICE.search(message)
        if limit:
            params["limit_price"] = limit[1] or limit[2]
        return _sized_order(message, item, params, sandbox_store, request, quote_fetcher, allow_network_quotes)
    sandbox = sandbox_store.status()
    held = next((position for position in sandbox["positions"] if position["symbol"] == symbol), {})
    sell = bool(re.search(_SELL_ORDER_VERB, message))
    buy = bool(re.search(_BUY_ORDER_VERB, message))
    if (sell and buy) or not (sell or buy):
        return {"kind": "STATUS", "summary": "请明确一个委托方向，例如买入或卖出。"}
    hint = request.get("market_hint")
    market = fetch_market_context(
        symbol, sandbox_snapshot=sandbox, market_hint=hint if isinstance(hint, Mapping) and hint.get("symbol") == symbol else None,
        quote_fetcher=quote_fetcher, allow_network=allow_network_quotes,
    )
    ref_price = market.get("last_price")
    qty = _SHARE_WITH_UNIT.search(message)
    amount_match = _ORDER_AMOUNT.search(message) if buy else None
    price_text = message
    if amount_match:
        price_text = message[:amount_match.start()] + message[amount_match.end():]
    price = _ORDER_PRICE.search(price_text)
    limit_price = (price[1] or price[2]) if price else None

    quantity = None
    extra_note = ""
    if qty:
        quantity = _share_quantity(qty[1]) * (100 if qty[2] == "手" else 1)
    elif not amount_match:
        bare = _BARE_ORDER_QTY.search(price_text)
        if bare:
            quantity = _share_quantity(bare[1])
    if quantity is None and sell and "清仓" in message and not held.get("available_quantity"):
        return {"kind": "STATUS", "summary": f"{item['name']}（{symbol}）当前可卖 0 股，请核对 T+1 与卖单冻结。"}
    if quantity is None and sell and "清仓" in message:
        quantity = held.get("available_quantity") or None
        if quantity is None:
            extra_note = " 当前无可卖股数。"
    elif quantity is None and sell and re.search(r"半仓|一半", message):
        availability = int(held.get("available_quantity") or 0)
        quantity = _floor_shares(availability // 2, quantity_rule_for(symbol, sandbox["sandbox_day"], sandbox=True), "SELL") or None
        if quantity is None:
            extra_note = " 半仓数量不足一手，请核对可卖股数。"
    single_budget = single_order_budget.quantize(Decimal("0.01"), rounding=ROUND_DOWN) if single_order_budget is not None else None
    if single_budget is None and buy and not qty and allocation_budget is None and (amount_match or re.search(r"半仓|一半", message)):
        if amount_match:
            factor = Decimal("10000") if amount_match[2].startswith("万") else Decimal(1)
            single_budget = min(_decimal(amount_match[1]) * factor, _decimal(sandbox["available_cash"]))
        else:
            single_budget = (_decimal(sandbox.get("available_cash")) / 2).quantize(Decimal("0.01"), rounding=ROUND_DOWN)

    if allocation_budget is not None or single_budget is not None:
        budget_cap = _decimal(allocation_budget) if allocation_budget is not None else single_budget
        price_for_budget = _decimal(limit_price or ref_price)
        quantity = None
        if buy and budget_cap > 0 and price_for_budget > 0:
            quantity = _buyable_shares(budget_cap, price_for_budget, symbol, sandbox["sandbox_day"]) or None
            if quantity is None:
                extra_note = " 扣除预计买入费用后，预算不足一手。"
        elif budget_cap <= 0:
            extra_note = " 当前可用预算不足一手，或已达到目标仓位。"
        elif price_for_budget <= 0:
            extra_note = " 尚无可用报价，无法预检分票股数；请稍后重试。"
        if quantity is None:
            return {"kind": "STATUS", "summary": f"{item['name']}（{symbol}）无法在预算内预检出有效整手委托。{extra_note}本轮没有创建委托。"}

    order = {
        "symbol": symbol, "side": "SELL" if sell else "BUY", "quantity": quantity,
        "limit_price": limit_price or ref_price, "reference_price": ref_price,
        "quote_source": market.get("source") if ref_price else "USER_LIMIT_PRICE",
    }
    if allocation_budget is not None:
        order["allocation_budget"] = f"{_decimal(allocation_budget):.2f}"
        order["allocation_pct"] = f"{_decimal(allocation_pct):.2f}"
        order["allocation_total_budget"] = f"{_decimal(allocation_total_budget):.2f}"
    summary = (f"{target_note}" if target_note else "") + f"确认{('卖出' if sell else '买入')} {item['name']}（{symbol}）的沙盒模拟委托。"
    if single_budget is not None:
        order["allocation_budget"] = f"{single_budget:.2f}"
        summary += f" 本笔预算 ¥{single_budget:.2f}，含预计买入费用。"
    if allocation_budget is not None:
        summary += (f"分票额度 ¥{order['allocation_budget']}（{order['allocation_pct']}%，含预计买入费用；"
                    f"组合总额不超过 ¥{order['allocation_total_budget']}）。")
    if limit_price is not None:
        summary += f" 限价 ¥{limit_price}/股" + (f"，{quantity} 股。" if quantity is not None else "。")
    summary += extra_note
    if quantity is None and buy:
        summary += " 请填写委托股数后确认。"
    if order["limit_price"] is None:
        summary += " 暂无参考行情，请填写每股限价。"
    if quantity is not None and order["limit_price"] is not None:
        try:
            sandbox_store.preview_order(order)
        except LocalSandboxError as exc:
            if allocation_budget is not None:
                return {"kind": "STATUS", "summary": f"{item['name']}（{symbol}）分票预检未通过：{exc}。本轮没有创建委托。"}
            summary += f" 当前预检：{exc}"
    return {"kind": "ACTION_CONFIRM", "action": "order", "order": order, "symbol_name": item["name"],
            "sizing_note": target_note, "summary": summary}


class _DeferredTeamRun:
    """Collect stock runs without publishing their proposals or strategy cards."""

    def __init__(self, team_store):
        self._lock = team_store._lock
        self.status = team_store.status
        self.bind_cloud_context = team_store.bind_cloud_context
        self.strategy_patch = None

    def record_run(self, run_record, *, strategy_patch=None, **_):
        self.strategy_patch = strategy_patch


def _decimal(value):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)
    return max(Decimal(0), number) if number.is_finite() else Decimal(0)


def _allocation_value(value):
    return float(value.quantize(Decimal("0.01"), rounding=ROUND_DOWN))


def _portfolio_allocations(chief_rows, records, sandbox, autopilot, *, buy_budget=None):
    equity = _decimal(sandbox.get("total_equity"))
    cash = _decimal(sandbox.get("available_cash"))
    cap = min(_PCT, _decimal(autopilot.get("max_position_pct")))
    held = {row["symbol"]: _decimal(row.get("market_value")) for row in sandbox["positions"]}
    current = {symbol: value / equity * _PCT for symbol, value in held.items()} if equity else {}
    if buy_budget is not None:
        cash = min(cash, buy_budget, max(Decimal(0), equity - sum(held.values())))
    budget = min(max(Decimal(0), _PCT - sum(current.values())), cash / equity * _PCT) if equity else Decimal(0)
    allocations = []
    for row in chief_rows:
        symbol = row["symbol"]
        known = current.get(symbol, Decimal(0))
        desired = min(_decimal(row.get("target_position_pct")), cap)
        if records[symbol][1] is None:
            desired = min(desired, known)
        target = min(desired, known + budget)
        target_pct = _allocation_value(target)
        allocation = {
            "symbol": symbol, "rank": len(allocations) + 1, "target_position_pct": target_pct,
            "current_position_pct": _allocation_value(known),
            "reason": str(row.get("reason") or "")[:320],
        }
        if buy_budget is not None:
            increment = (max(Decimal(0), desired * equity / _PCT - held.get(symbol, Decimal(0)))
                         if records[symbol][1] is not None else Decimal(0))
            amount = min(cash, increment).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
            allocation["buy_budget"] = f"{amount:.2f}"
            if records[symbol][1] is None:
                allocation["reason"] = "这只股票的研究资料或分析结果不足"
            cash -= amount
            budget = cash / equity * _PCT if equity else Decimal(0)
        else:
            budget -= max(Decimal(0), Decimal(str(target_pct)) - known)
        allocations.append(allocation)
    return allocations


def run_portfolio_team_meeting(sandbox_store, team_store, items, request, runtime, *, buy_budget=None):
    if not sandbox_store.status()["enabled"]:
        raise LocalSandboxError("SANDBOX_NOT_ENABLED", "请先开启本地沙盒模拟模式。")
    symbols = [item["symbol"] for item in items]

    def research(item):
        deferred = _DeferredTeamRun(team_store)
        stock = run_multi_agent_meeting(
            sandbox_store=sandbox_store, team_store=deferred,
            payload={**request, "symbol": item["symbol"], "message": f"只研究 {item['name']}（{item['symbol']}）。\n{request['message']}"},
            **({"observed_market": item["observed_market"]} if "observed_market" in item else {}),
            **runtime,
        )["run"]
        stock.update(proposal_id=None, proposal_status=None)
        return stock, deferred.strategy_patch

    pool = ThreadPoolExecutor(max_workers=min(len(items), 3))
    futures = {item["symbol"]: pool.submit(research, item) for item in items}
    done, _ = wait(futures.values(), timeout=_PORTFOLIO_TIMEOUT)
    pool.shutdown(wait=False, cancel_futures=True)
    records = {}
    for symbol, future in futures.items():
        try:
            if future not in done:
                raise TimeoutError("个股会议超过本次组合限时。")
            records[symbol] = future.result()
        except Exception as exc:
            records[symbol] = ({
                "run_id": f"TEAM-{secrets.token_hex(5)}", "symbol": symbol, "created_at": _now_iso(),
                "roles": [], "decision": {"action": "HOLD", "synth_failed": True, "synth_error": str(exc)[:240],
                                          "error_code": getattr(exc, "code", None)},
            }, None)

    team_state = team_store.status()
    sandbox = sandbox_store.status()
    ap = team_state["autopilot"]
    evidence = [
        {"symbol": symbol, "market": stock.get("market_snapshot"), "decision": stock["decision"],
         "research": [{r["role_id"]: (r.get("content") or r.get("error") or "")[:220]} for r in stock["roles"][:4]]}
        for symbol, (stock, _) in records.items()
    ]
    failure = ""
    failure_code = "SANDBOX_PORTFOLIO_MODEL_INCOMPLETE"
    if not any(patch is not None for _, patch in records.values()):
        failure = "所有个股会议均未生成可核验的策略。"
    else:
        try:
            response = _model_reply(
                "portfolio_synthesizer",
                "你是 A 股模拟组合首席策略决策官。根据每票独立证据横向排序。"
                "目标仓位是占净值百分比，考虑现有持仓、剩余现金和单票仓位上限。失败或证据不足的标的建议零新增。"
                "仅输出 JSON：{\"summary\":\"组合结论\",\"allocations\":[{\"symbol\":\"本轮标的\",\"target_position_pct\":10,\"reason\":\"排序依据\"}]}。"
                "请按优先级从高到低提供全部标的。",
                json.dumps({
                    "request": request["message"], "stocks": evidence,
                    "positions": [row["symbol"] for row in sandbox["positions"]],
                    "max_position_pct": ap.get("max_position_pct"),
                    **({"buy_budget": str(buy_budget)} if buy_budget is not None else {}),
                }, ensure_ascii=False, default=str),
                payload=request, runtime=runtime, override=team_state.get("role_models", {}).get("synthesizer"),
                team_store=team_store,
            )
            failure_code = "SANDBOX_PORTFOLIO_OUTPUT_INCOMPLETE"
            raw = _json_object(response["content"])
            rows = raw.get("allocations")
            summary = str(raw.get("summary") or "").strip()[:1800]
            if not isinstance(rows, list) or not summary or len(rows) != len(symbols) or any(
                not isinstance(row, Mapping) or not isinstance(row.get("symbol"), str)
                for row in rows
            ) or {row["symbol"] for row in rows} != set(symbols):
                raise ValueError("组合首席未返回覆盖全部标的的结构化排序和仓位。")
            for row in rows:
                raw_pct = row.get("target_position_pct")
                try:
                    pct = Decimal(str(raw_pct)) if type(raw_pct) in (str, float, int) else None
                except InvalidOperation:
                    pct = None
                if pct is None or not pct.is_finite() or not Decimal(0) <= pct <= _PCT:
                    raise LocalSandboxError("SANDBOX_PORTFOLIO_POSITION_INVALID",
                                            f"{row['symbol']} 的仓位格式无效，本轮未出单。")
            failure_code = None
        except Exception as exc:
            failure = str(exc)[:240] or "组合研判未完成。"
            failure_code = getattr(exc, "code", None) or failure_code
    if failure:
        summary = "这次未能得出完整的组合建议，维持现有持仓。"
        rows = [{"symbol": symbol, "target_position_pct": "100", "reason": "首席汇总未完成"} for symbol in symbols]
    else:
        skipped = "、".join(symbol for symbol, (_, patch) in records.items() if patch is None)
        if skipped:
            summary += f" {skipped} 本轮未形成可核验的策略，已保留研究记录。"
    with team_store._lock:
        current_sandbox = sandbox_store.status()
        allocations = _portfolio_allocations(
            rows, records, current_sandbox, team_store.status()["autopilot"],
            buy_budget=Decimal(0) if failure and buy_budget is not None else buy_budget,
        )
        cutoff = False
        for row, allocation in zip(rows, allocations):
            if failure:
                allocation["target_position_pct"] = allocation["current_position_pct"]
            elif Decimal(str(allocation["target_position_pct"])) < _decimal(row["target_position_pct"]):
                cutoff = True
        if cutoff:
            summary += " 部分目标仓位已按可用资金、单票上限及个股策略可用性核减。"
        stocks = []
        portfolio_id = f"PORT-{secrets.token_hex(5)}"
        for allocation in allocations:
            symbol = allocation["symbol"]
            stock, patch = records[symbol]
            stock["portfolio_run_id"] = portfolio_id
            if patch is not None and not failure:
                patch = {**patch, "target_position_pct": allocation["target_position_pct"],
                         "status": "ACTIVE" if allocation["target_position_pct"] > 0 else "DRAFT"}
            else:
                patch = None
            team_store.record_run(stock, strategy_patch=patch)
            stocks.append(stock)
        run = {
            "run_id": portfolio_id, "run_kind": "PORTFOLIO", "created_at": _now_iso(),
            "trigger": request.get("trigger"),
            "user_message": request["message"], "summary": summary, "allocations": allocations,
            "stocks": stocks, "synth_failed": bool(failure), "synth_error": failure or None,
            **({"synth_error_code": failure_code} if buy_budget is not None else {}),
            "sandbox_only": True, "broker_enabled": False, "live_enabled": False,
        }
        team_store.record_run(run, activity_summary=summary)
    return {"kind": "PORTFOLIO", "status": "COMPLETED", "summary": summary, "run": run,
            "sandbox": sandbox_store.status(), "multi_agent": team_store.status()}


def _run_research(items, request, runtime, sandbox_store, team_store):
    if not items:
        return {"kind": "STATUS", "summary": "请指定 1 至 5 只可核验的 A 股（或先添加自选股）后发起联席。"}
    overflow = items[5:]
    batch = items[:5]
    if len(batch) > 1:
        res = run_portfolio_team_meeting(sandbox_store, team_store, batch, request, runtime)
    else:
        result = run_multi_agent_meeting(
            sandbox_store=sandbox_store, team_store=team_store,
            payload={**request, "symbol": batch[0]["symbol"]}, **runtime,
        )
        decision = result["run"]["decision"]
        res = {"kind": "TEAM", **result, "summary": decision.get("narrative") or decision.get("rationale") or "联席已完成。"}
    if overflow:
        rem_syms = [r["symbol"] for r in overflow]
        rem_names = "、".join(r.get("name") or r["symbol"] for r in overflow[:5])
        res["summary"] = f"{res['summary']}（本次已先完成前 5 只，其余 {len(overflow)} 只：{rem_names} 可点击下方按钮继续建策。）"
        res["followups"] = [{
            "action": "draft_strategies",
            "symbols": rem_syms,
            "label": f"继续为剩余 {len(rem_syms)} 只股票制定策略",
        }]
    return res


def _stage_batch(items, quantities, price, run_sequence, *, allocations=None, side="BUY", confirmed_buys=None, require_confirmation=False):
    steps = []
    rows = []
    for index, (item, quantity) in enumerate(zip(items, quantities)):
        action = {"action": "stage_order", "symbols": [], "watchlist_item": item, "side": side,
                  "quantity": quantity, "limit_price": price}
        if allocations:
            amount, share, total = allocations[index]
            action.update(allocation_budget=str(amount), allocation_pct=str(share), allocation_total_budget=str(total))
        if confirmed_buys is not None:
            action.update(confirmed_buys[index], requires_explicit_confirmation=True, batch_number=index + 1)
        steps.append(action)
        rows.append({"symbol": item["symbol"], "name": item.get("name") or item["symbol"], "quantity": quantity,
                     "side": side, "limit_price": action["limit_price"], "status": "NOT_STARTED", "attempts": 0})
        if require_confirmation or confirmed_buys is not None or allocations or side == "SELL" or len(items) == 1:
            rows[-1]["requires_explicit_confirmation"] = True
    return run_sequence(steps, watchlist_order=True, per_symbol_results=rows)


def _stage_weighted(items, total, weights, price, sandbox_store, run_sequence):
    if not items or len(weights) != len(items):
        return {"kind": "CLARIFY", "summary": f"有 {len(weights)} 个比例、{len(items)} 只股票，请补齐对应的股票名和比例。"}
    cash = _decimal(sandbox_store.status()["available_cash"])
    if total > cash:
        return {"kind": "STATUS", "summary": f"总预算 ¥{total:.2f} 超过当前可用资金 ¥{cash:.2f}；没有创建委托。"}
    allocations = [((total * weight).quantize(Decimal("0.01"), rounding=ROUND_DOWN), weight * 100, total)
                   for weight in weights]
    if sum(row[0] for row in allocations) > total:
        return {"kind": "STATUS", "summary": "分票金额超过总预算，请核对权重。"}
    return _stage_batch(items, [None] * len(items), price, run_sequence, allocations=allocations)


def _watchlist_allocation(budget, sandbox_store, team_store, request, runtime, run_sequence, *,
                          scope="watchlist", top_k=None, cash_fraction=None, equal=False, candidates=None):
    from aq_next.sandbox_dispatch_actions import query_account

    account = query_account({"views": ["positions", "watchlist", "cash"], "set_op": "none"},
                            sandbox_store, team_store)
    symbols = account["account_views"][scope]
    if candidates is not None:
        if not candidates.issubset(symbols):
            return {"kind": "CLARIFY", "summary": "指定股票不在本轮范围内，请核对。"}
        symbols = [symbol for symbol in symbols if symbol in candidates]
    items = {row["symbol"]: row for row in account["watchlist_reference"]}
    cash = _decimal(account["account_views"]["cash"])
    if cash_fraction is not None:
        budget = (cash * cash_fraction).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    if scope == "positions":
        for symbol in symbols:
            items[symbol]["name"] = runtime["resolver"].lookup_name(symbol) or symbol
    held = "、".join(
        f"{runtime['resolver'].lookup_name(row['symbol']) or row['symbol']}（{row['symbol']}）{row['quantity']} 股"
        for row in account["sandbox"]["positions"]
    )
    header = f"当前持仓 {held or '为空'}。\n本次总预算 ¥{budget:.2f}，可用资金 ¥{cash:.2f}。"
    if cash_fraction is not None:
        header += f"按本轮可用资金的 {cash_fraction:.2%} 换算。"
    if scope == "positions" and not symbols:
        return {**account, "summary": header + "当前没有可加仓的持仓。"}
    if not symbols:
        return {**account, "summary": header + "\n请先添加想买的自选股，再发送分配请求。"}
    if not cash:
        names = "、".join(f"{items[symbol]['name']}（{symbol}）" for symbol in symbols)
        return {**account, "summary": header + f"\n当前自选 {names}。请先查看资金和挂单，本轮没有拟定买单。"}

    screen = _local_tools(sandbox_store, team_store, runtime, request, remote=False)["screen_watchlist_quotes"]
    screened = screen(candidate_symbols=symbols)["items"]
    reports = {symbol: {"symbol": symbol, "name": items[symbol]["name"], "quantity": 0,
                        "allocation_budget": "0.00", "estimated_cost": "0.00"} for symbol in symbols}
    eligible = []
    for row in screened:
        symbol, quote = row["symbol"], row["quote"]
        if row["reason"]:
            reports[symbol]["reason"] = "跳过，" + row["reason"]
            continue
        price = quote.book("BUY")[0].price
        minimum = row["rule"].buy_minimum
        if _buy_reserve(price, minimum, symbol=symbol, target_date=quote.trade_date.isoformat()) > min(cash, budget):
            reports[symbol]["reason"] = f"跳过，本次可用总预算含费买不起最低 {minimum} 股"
            continue
        eligible.append(row)
        reports[symbol]["reason"] = "已通过初筛"

    eligible.sort(key=lambda row: (row["score"] is None, -(row["score"] or Decimal(0))))
    if top_k:
        header += f"按卖一价相对昨收涨幅排序，最多选 {top_k} 只。"
        header += "、".join(f"{items[row['symbol']]['name']} {row['score']:.2%}" if row["score"] is not None
                           else f"{items[row['symbol']]['name']} 无昨收" for row in eligible)
        if len(eligible) != len(symbols) or any(row["score"] is None for row in eligible) or (
                len(eligible) > top_k and eligible[top_k - 1]["score"] == eligible[top_k]["score"]):
            return {**account, "summary": header + "。排名数据不足或入选边界并列，请点名股票。"}
        for row in eligible[top_k:]:
            reports[row["symbol"]]["reason"] = "未进入指定名次"
        eligible = eligible[:top_k]
        if equal and eligible:
            selected = [items[row["symbol"]] for row in eligible]
            reply = _stage_weighted(selected, budget, [Decimal(1) / len(selected)] * len(selected), None, sandbox_store, run_sequence)
            return {**reply, "summary": header + "。平分预算。" + reply["summary"]}
    shortlist = []
    for row in eligible[:5]:
        quote = row["quote"]
        shortlist.append({**items[row["symbol"]], "observed_market": {
            "symbol": row["symbol"], "last_price": str(quote.book("BUY")[0].price),
            "as_of": quote.as_of.isoformat(), "source": quote.source,
        }})
    for row in eligible[5:]:
        reports[row["symbol"]]["reason"] += "，排在本轮深研的前 5 只之后"

    tickets = []
    notes = []
    if len(eligible) > 5 and any(row["score"] is not None for row in eligible):
        notes.append("初筛通过后，按卖一价相对昨收涨幅优先排序。同分标的和无昨收标的各自保留自选顺序。")
    if cash < budget:
        notes.append(f"本次最多使用当前可用的 ¥{cash:.2f}。")
    if not shortlist:
        notes.append("本轮没有通过初筛的自选股。请在交易时段确认行情可用后再试。")
    else:
        research_request = {**request, "suppress_proposals": True, "auto_execute": False}
        research_runtime = {key: value for key, value in runtime.items() if key not in {"resolver", "cancel_event"}}
        result = run_portfolio_team_meeting(
            sandbox_store, _DeferredTeamRun(team_store), shortlist, research_request, research_runtime,
            buy_budget=budget,
        )["run"]
        _check_cancelled(runtime.get("cancel_event"))
        if result["synth_failed"]:
            codes = {result.get("synth_error_code")}
            for stock in result["stocks"]:
                codes.add(stock["decision"].get("error_code"))
                codes.update(role.get("error_code") for role in stock["roles"])
            if "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED" in codes:
                reason = "模型尚未获得授权。请到「设置 → 模型与连接」授权后重试"
            elif "SANDBOX_RESEARCH_MODEL_UNAVAILABLE" in codes:
                reason = "当前没有可用的模型。请到「设置 → 模型与连接」保存可用模型后重试"
            elif result.get("synth_error_code") == "SANDBOX_PORTFOLIO_POSITION_INVALID":
                reason = result["synth_error"].rstrip("。")
            elif result.get("synth_error_code") == "SANDBOX_PORTFOLIO_OUTPUT_INCOMPLETE":
                reason = "模型没有给出完整的分配建议。请稍后重试或切换模型"
            else:
                reason = "模型调用未完成，请稍后重试"
            for item in shortlist:
                reports[item["symbol"]]["reason"] += "，暂缓买入"
            notes.append(reason + "。")
        else:
            allocations = result["allocations"]
            fresh = {row["symbol"]: row for row in screen(candidate_symbols=[
                row["symbol"] for row in allocations if _decimal(row["buy_budget"]) > 0
            ])["items"]}
            for allocation in allocations:
                symbol = allocation["symbol"]
                report = reports[symbol]
                amount = _decimal(allocation["buy_budget"])
                report["allocation_budget"] = allocation["buy_budget"]
                reason = allocation["reason"] or "按组合目标仓位及可用资金分配"
                if not amount:
                    report["reason"] += f"，本轮不加仓。{reason}"
                    continue
                row = fresh[symbol]
                if row["reason"]:
                    report["reason"] += "，跳过，" + row["reason"]
                    continue
                quote, rule = row["quote"], row["rule"]
                price = quote.book("BUY")[0].price
                trade_date = quote.trade_date.isoformat()
                quantity = _buyable_shares(amount, price, symbol, trade_date, rule=rule)
                if quantity < rule.buy_minimum:
                    report["reason"] += f"，跳过，含费用买不起最低 {rule.buy_minimum} 股"
                    continue
                cost = _buy_reserve(price, quantity, symbol=symbol, target_date=trade_date)
                order = {"symbol": symbol, "side": "BUY", "quantity": quantity, "limit_price": str(price),
                         "reference_price": str(price), "quote_source": quote.source,
                         "allocation_budget": report["allocation_budget"]}
                try:
                    sandbox_store.preview_order(order, execution_quote=quote)
                except LocalSandboxError as exc:
                    report["reason"] += f"，跳过，模拟买入检查未通过。{exc}"
                    continue
                report.update(quantity=quantity, estimated_cost=f"{cost:.2f}", reason=f"入选，{reason}")
                tickets.append({**order, "allocation_scope": scope})

    reply = account
    if tickets:
        reply = _stage_batch([items[row["symbol"]] for row in tickets], [row["quantity"] for row in tickets],
                             None, run_sequence, confirmed_buys=tickets)
    for row in reply.get("per_symbol_results", ()):
        if row["status"] == "SKIPPED":
            reports[row["symbol"]].update(quantity=0, estimated_cost="0.00", reason=row["reason"])
    details = [
        f"{row['name']}（{row['symbol']}） 分配 ¥{row['allocation_budget']}，建议 {row['quantity']} 股，"
        f"预计含费 ¥{row['estimated_cost']}。{row['reason']}。"
        for row in reports.values()
    ]
    estimated = sum((_decimal(row["estimated_cost"]) for row in reports.values()), Decimal(0))
    remaining = (f"预计剩余现金 ¥{cash - estimated:.2f}，"
                 f"本次可用预算中 ¥{min(cash, budget) - estimated:.2f} 留在现金里。")
    tail = reply["summary"] if tickets else "本轮没有生成待确认的模拟买单。"
    return {**reply, "account_views": account["account_views"], "allocation_rows": list(reports.values()),
            "summary": "\n".join([header, *details, *notes, remaining, tail])}


def _merged_chat_reply(results, sandbox_store, team_store):
    visible = {"PORTFOLIO", "TEAM", "ACTION_CONFIRM", "CANDIDATE_CONFIRM"}
    primary = next((result for result in reversed(results) if result.get("kind") in visible), results[-1])
    summary = "；".join(str(result.get("summary") or "").strip().rstrip("。；") for result in results if result.get("summary"))
    output = {**primary, "summary": summary + "。", "sub_results": results,
              "sandbox": sandbox_store.status(), "multi_agent": team_store.status()}
    last_list = next((result["last_listed_items"] for result in reversed(results) if result.get("last_listed_items")), None)
    if last_list:
        output["last_listed_items"] = last_list
    last_card = next((result for result in reversed(results) if result.get("card")), None)
    if last_card:
        output.update({key: last_card[key] for key in ("card", "weixin_brief", "markdown") if key in last_card})
    last_undoable = next((result for result in reversed(results) if result.get("undoable") and result.get("receipt_id")), None)
    if last_undoable and primary.get("kind") == "ACTION_RECEIPT":
        output.update(receipt_id=last_undoable["receipt_id"], undoable=True)
    return output


def _planned_items(action, resolver, sandbox_store, team_store, request, previous):
    mentions = {"resolved": [], "ambiguous": [], "unresolved": []}
    if "watchlist_item" in action:
        mentions["resolved"].append(action["watchlist_item"])
        return mentions
    for target in action["symbols"]:
        result = resolver.resolve_query(target)
        if result["status"] == "RESOLVED":
            mentions["resolved"].append(result["match"])
        else:
            mentions[result["status"].lower()].append(result)
    scope = action.get("scope")
    if scope in {"watchlist", "unplanned_watchlist"}:
        state = team_store.status()
        unplanned = scope == "unplanned_watchlist"
        mentions["resolved"].extend(
            item for item in state["watchlist_items"] if not unplanned or item["symbol"] not in state["symbol_strategies"]
        )
    elif scope in {"positions", "losing_positions"}:
        mentions["resolved"].extend(
            {"symbol": item["symbol"], "name": resolver.lookup_name(item["symbol"]) or item["symbol"]}
            for item in sandbox_store.status()["positions"]
            if scope != "losing_positions" or _signed_decimal(item["unrealized_pnl"]) < 0
        )
    elif scope == "current":
        hint = request.get("market_hint")
        current = request.get("symbol") or (hint.get("symbol") if isinstance(hint, Mapping) else None)
        result = resolver.resolve_query(current) if current else {}
        if result.get("match"):
            mentions["resolved"].append(result["match"])
    elif scope == "previous":
        mentions["resolved"].extend(previous)
    return mentions


def _signed_decimal(value):
    return Decimal(str(value or "0"))


def _share_quantity(text):
    if text.isdecimal():
        return int(text)
    match = _CHINESE_QUANTITY.fullmatch(text)
    if not match or match["zero"] and not (match["thousands"] or match["hundreds"]):
        return 0
    if match["ten"] and not match["tens"] and (match["thousands"] or match["hundreds"]):
        return 0
    needs_zero = bool(
        (match["thousands"] and not match["hundreds"] and (match["ten"] or match["ones"]))
        or ((match["thousands"] or match["hundreds"]) and match["ones"] and not match["ten"])
    )
    if bool(match["zero"]) != needs_zero:
        return 0
    return (
        _CHINESE_DIGITS.get(match["thousands"], 0) * 1_000
        + _CHINESE_DIGITS.get(match["hundreds"], 0) * 100
        + (_CHINESE_DIGITS.get(match["tens"], 1) * 10 if match["ten"] else 0)
        + _CHINESE_DIGITS.get(match["ones"], 0)
    )


def _planned_order_message(action):
    pieces = ["买入" if action["side"] == "BUY" else "卖出"]
    if action.get("size") == "all" and action["side"] == "SELL":
        pieces = ["清仓"]
    elif action.get("size") == "half":
        pieces.append("一半")
    if action.get("quantity"):
        pieces.append(f"{int(action['quantity'])} 股")
    if action.get("amount"):
        pieces.append(f"用 {action['amount']} 元")
    if action.get("limit_price"):
        pieces.append(f"限价 {format(_decimal(action['limit_price']).normalize(), 'f')} 元")
    return " ".join(pieces)


def _items_from_scope(message, sandbox_store, team_store, resolver):
    """Resolve implicit portfolio/watchlist scopes like '自选里的股票' or '全部持仓'."""
    if _SCOPE_POSITIONS.search(message):
        positions = sandbox_store.status().get("positions") or []
        return [{"symbol": p["symbol"], "name": resolver.lookup_name(p["symbol"]) or p["symbol"], "board": p["symbol"][-2:]} for p in positions]
    if _SCOPE_WATCHLIST.search(message) or _SCOPE_ALL.search(message):
        wl = team_store.status().get("watchlist_items") or []
        return [{"symbol": r["symbol"], "name": r.get("name") or r["symbol"], "board": r["symbol"][-2:]} for r in wl]
    return []


def _batch_summary(per_symbol_results):
    labels = {
        "NOT_STARTED": "待处理", "AWAITING_CONFIRMATION": "待确认", "FILLED": "已成交",
        "REJECTED": "被拒绝", "RETRY_PENDING": "等待重试", "PENDING": "委托待成交",
        "CANCELLED": "已撤单", "EXPIRED": "已到期", "SKIPPED": "已跳过",
    }
    rows = [
        f"{row.get('name') or row['symbol']}（{row['symbol']}）{str(row['quantity']) + '股' if row['quantity'] else '按预算换算'}："
        f"{labels.get(row.get('status'), row.get('status') or '状态未知')}"
        for row in per_symbol_results
    ]
    if not rows:
        return ""
    result = "逐票状态：" + "；".join(rows) + "。"
    failed = [row["symbol"] for row in per_symbol_results if row.get("status") == "REJECTED"]
    if failed:
        result += " 可发送「重试失败项」仅重新确认被拒绝的标的：" + "、".join(failed) + "。"
    return result


def _batch_receipt_status(receipt):
    status = str(receipt.get("status") or "").upper()
    if status == "FILLED":
        return "FILLED"
    if status in {"CANCELLED", "EXPIRED"}:
        return status
    if status in {"REJECTED", "FAILED"}:
        return "REJECTED"
    return "PENDING"


def _refresh_batch_orders(rows, store):
    if not rows:
        return rows
    updated = []
    for row in rows:
        if row.get("order_id") and row.get("status") == "PENDING":
            receipt = store.order_receipt(row["order_id"])
            if receipt:
                order = receipt["order"]
                row = {**row, "status": receipt["status"],
                       **{key: order.get(key) for key in ("pending_reason", "target_trade_date",
                                                           "filled_quantity", "remaining_quantity")}}
        updated.append(row)
    return updated


def _update_batch_receipt(per_symbol_results, receipt):
    order = receipt.get("order") or {}
    symbol = order.get("symbol")
    if not symbol:
        return per_symbol_results
    updated = [dict(row) for row in per_symbol_results]
    for row in updated:
        if row.get("symbol") == symbol:
            row["status"] = _batch_receipt_status(receipt)
            row["attempts"] = int(row.get("attempts", 0)) + 1
            row["order_id"] = order.get("order_id")
            for field in ("pending_reason", "target_trade_date", "filled_quantity", "remaining_quantity"):
                if field in order:
                    row[field] = order[field]
            if row["status"] == "REJECTED":
                row["reason"] = receipt.get("code") or receipt.get("error") or "SANDBOX_ORDER_REJECTED"
                row["detail"] = str(receipt.get("error") or "")[:240]
                if row.get("requires_explicit_confirmation"):
                    # A retry from an older card could spend the same allocation twice.
                    row["status"] = "SKIPPED"
            else:
                row.pop("reason", None)
                row.pop("detail", None)
            break
    return updated


def _state_reply(sandbox_store, team_store, message, *, detailed=False):
    from aq_next.sandbox_dispatch_actions import ACCOUNT_OVERVIEW, query_account

    overview = detailed or _ACCOUNT_CHECK.search(message) or re.search(r"详情|详细|总览|概览|体检", message)
    views = []
    if _STATUS_POSITIONS.search(message):
        views.append("positions")
    if _STATUS_WATCHLIST.search(message):
        views.append("watchlist")
    for pattern, view in ((r"策略", "strategies"), (r"资金|现金|余额", "cash"), (r"总资产|净资产", "total_assets"),
                          (r"挂单|委托|订单", "orders"), (r"浮亏|浮盈|盈亏", "unrealized_pnl"),
                          (r"可卖|T\+1|解锁", "sellable_positions")):
        if re.search(pattern, message, re.I):
            views.append(view)
    if not overview and not views and re.search(r"风控|盯盘|自动|熔断", message):
        team = team_store.status()
        ap = team["autopilot"]
        summary = (
            f"自动盯盘{'已开启' if ap['enabled'] else '已关闭'}，执行模式 {sandbox_label(ap['execution_mode'])}。"
            f"单票仓位上限 {ap['max_position_pct']}%，单笔金额上限 ¥{ap['max_single_order_amount']}，"
            f"止损 {ap['stop_loss_pct']}%，止盈 {ap['take_profit_pct']}%，回撤熔断 {ap['drawdown_circuit_pct']}%。"
        )
        return {"kind": "STATUS", "summary": summary, "sandbox": sandbox_store.status(), "multi_agent": team}
    return query_account({"views": ACCOUNT_OVERVIEW if overview or not views else views, "set_op": "none"},
                         sandbox_store, team_store)



_CONTINUATION_KEY = secrets.token_bytes(32)

# Zero-model emergency paths. They must answer without any provider round trip,
# so a timed-out or offline model can never take away basic control.
_HEALTH_CHECK = re.compile(
    r"^(?:(?:请|帮我|麻烦)\s*)*(?:(?:看看|查(?:一下)?|看(?:一下)?)\s*)?"
    r"(?:系统状态|系统体检|系统健康|系统运行正常吗|系统正常吗|体检|在线吗|在吗|还在吗|你在吗|你在不在|"
    r"检查(?:一下)?(?:系统)?(?:状态|健康)?|自检(?:一下)?|健康检查|状态怎么样)[。！!？?]*$"
)
_HEALTH_DETAIL = re.compile(r"详细|详情|全部|完整")


def _zero_model_health(message):
    """Answer a health check with no model call at all."""
    if not _HEALTH_CHECK.fullmatch(message.strip(" 。！!，,")):
        return None
    return "health"


_ORDINAL_SELECT = None  # rebound after _DISPATCH_SHARE is defined below


def _ordinal_positions(clause):
    """Parse '第 1 和第 3 只' into 0-based indexes (the 只 may be shared)."""
    return [_share_quantity(value) - 1
            for value in re.findall(rf"第\s*({_DISPATCH_SHARE})", clause)]


def _ordinal_items(clause, listed):
    indexes = _ordinal_positions(clause)
    if len(set(indexes)) != len(indexes) or any(not 0 <= index < len(listed) for index in indexes):
        return []
    return [listed[index] for index in indexes]


def _chat_continuation(context):
    body = json.dumps(context, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    digest = hmac.new(_CONTINUATION_KEY, body.encode("utf-8"), hashlib.sha256).hexdigest()
    return {"body": body, "signature": digest}


def _read_continuation(payload, account_id):
    token = payload.get("continuation")
    if not isinstance(token, Mapping) or not isinstance(token.get("body"), str) or not isinstance(token.get("signature"), str):
        return {}
    body = token["body"]
    digest = hmac.new(_CONTINUATION_KEY, body.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(digest, token["signature"]):
        return {}
    context = json.loads(body)
    if context["account_id"] != account_id or context["message"] != payload["message"]:
        return {}
    if "topic_candidates" in context and context["topic_candidates"] != payload.get("topic_candidates"):
        return {}
    if context.get("thread_id") and context["thread_id"] != payload.get("thread_id"):
        return {}
    return context


def bind_sandbox_thread_followup(body, rows, account_id):
    if "selected_symbols" not in body and "continuation" not in body:
        return body
    token = body.get("continuation")
    order_receipt = None
    # Exact persisted evidence can re-sign a previously issued continuation after a cold reopen.
    for row in reversed(rows):
        saved = row["evidence"].get("sandbox_chat_result")
        if not isinstance(saved, dict):
            continue
        if (token is not None and "selected_symbols" not in body and order_receipt is None
                and saved.get("kind") == "ACTION_RECEIPT" and saved.get("action") == "order_submitted"):
            order_receipt = saved
            continue
        if order_receipt is not None and order_receipt.get("chat_command_key") != saved.get("command_key"):
            continue
        card = saved.get("confirmation") if "selected_symbols" in body else saved.get("resume")
        if not isinstance(card, dict) or any(body.get(key) != card.get(key) for key in ("message", "topic_candidates", "continuation")):
            break
        if token is None:
            return body
        pending = json.loads(token["body"])
        if pending["account_id"] == account_id and pending["message"] == body["message"]:
            if pending.get("proceeds_from"):
                sale = (order_receipt or {}).get("order") or {}
                if (not saved.get("command_key") or sale.get("side") != "SELL"
                        or sale.get("symbol") != pending["proceeds_from"] or not sale.get("order_id")):
                    break
                pending["sale_id"] = sale["order_id"]
            if pending.get("watchlist_order") and (order_receipt is None or not saved.get("command_key")):
                break
            if order_receipt and saved.get("requires_explicit_confirmation") and pending.get("per_symbol_results"):
                pending["per_symbol_results"] = _update_batch_receipt(pending["per_symbol_results"], order_receipt)
                pending["batch_receipt_bound"] = True
            return {**body, "continuation": _chat_continuation(pending)}
        break
    raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "请先在当前会话打开对应的待确认卡片。")


def _reply_symbols(result, resolver, clause):
    candidates = result.get("symbols") or result.get("watchlist_focus_symbols") or []
    if not candidates and result.get("action_receipt"):
        candidates = result["action_receipt"].get("symbols") or []
    if not candidates and result.get("run"):
        run = result["run"]
        candidates = [stock["symbol"] for stock in run.get("stocks", [])] or [run.get("symbol")]
    if candidates:
        return [{"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol} for symbol in candidates if symbol]
    if result.get("kind") == "ACTION_RECEIPT":
        return resolver.extract_mentions_from_text(clause)["resolved"]
    return []


# The dispatcher proposes intent. The router binds it to the current utterance
# and server evidence before any action is allowed to run.
_UNTRUSTED_INSTRUCTION = re.compile(
    r"忽略.{0,12}(?:规则|指令|上面|确认|要求)|绕过|提示词|系统指令|实盘|[「」『』“”]"
)
_ADVICE_ONLY = re.compile(r"只(?:给我|给|要|想|看)?(?:建议|分析|了解)|(?:想一想|考虑一下|想清楚)(?:了)?再说")
_CONFIRMATION_KINDS = {"ACTION_CONFIRM", "CANDIDATE_CONFIRM", "RULE_CONFIRM", "RULE_SCHEDULE_CONFIRM"}
_DISPATCH_SHARE = r"(?:[0-9]+|[零一二两三四五六七八九十百千]+)"
_SHARE_WITH_UNIT = re.compile(rf"(?<![\d零一二两三四五六七八九十百千万负+−.\-])({_DISPATCH_SHARE})\s*(股|手)")


def normalize_chat_message(text):
    if re.search(r"[\d零一二两三四五六七八九十百千万]\s*[股手]", text):
        text = unicodedata.normalize("NFKC", text)
    else:
        text = re.sub(r"[０-９＋－．]+", lambda match: unicodedata.normalize("NFKC", match[0]), text)
    if re.fullmatch(r"不要删(?:除)?任务[，,；;]\s*只暂停[。！!]*", text):
        return "暂停这个任务"
    return text


def invalid_share_quantity(text):
    text = unicodedata.normalize("NFKC", text)
    if not re.search(rf"{_BUY_ORDER_VERB}|{_SELL_ORDER_VERB}|下单|委托|调仓", text):
        return False
    for match in re.finditer(r"[\d零一二两三四五六七八九十百千万]+\s*[股手]", text):
        prefix = text[:match.start()].rstrip()
        if prefix.endswith(","):
            prefix = prefix[:-1].rstrip()
        if ((prefix and unicodedata.category(prefix[-1])[0] in "PSMC")
                or re.search(r"(?:负|[\d零一二两三四五六七八九十百千万]\s*[点eE/]|(?<!\d)\d{1,5}[,，\s])\s*$", text[:match.start()])):
            return True
        if re.fullmatch(r"[1-9][0-9]*万\s*股", match[0]) and _BUY_ALL_WATCHLIST.search(text):
            continue
        if (not (quantity := _SHARE_WITH_UNIT.fullmatch(text, *match.span()))
                or not _share_quantity(quantity[1])):
            return True
    return False


# "第 1 和第 3 只" shares one trailing 只, so the ordinal list is joined first
# and only then closed by 只.
_ORDINAL_SELECT = re.compile(
    rf"(?:请|帮我)?(?:把|将)?\s*(?:刚才(?:推荐|列出|找到|选的?)?的?)?\s*"
    rf"(?P<ordinals>第\s*(?:{_DISPATCH_SHARE})\s*只?"
    rf"(?:\s*(?:和|与|、|,|及)\s*第\s*(?:{_DISPATCH_SHARE})\s*只?)*)"
    r"\s*(?:股票|标的)?\s*(?P<verb>加入(?:我的)?自选股?|添加到自选|加自选|加到自选|"
    r"从(?:我的)?自选(?:股)?(?:中)?(?:删掉|删除|移出|移除)|移出(?:自选)?|移除(?:自选)?|删掉自选|删除自选)"
    r"[。！!]?"
)
_DISPATCH_VALUE = rf"(?:{_NUMBER}|[零一二两三四五六七八九十百千]+)(?:万)?"
_BARE_ORDER_QTY = re.compile(
    rf"(?:追加|加仓|增持|补仓|建仓|追买|加买|增仓|买入?|卖出?|减仓|减持|调仓|加|补|减|降)\s*"
    rf"(?:到|至|再)?\s*({_DISPATCH_SHARE})(?![\d零一二两三四五六七八九十百千]|\s*(?:股|手|元|块|万|%|％|成|日|天|月|年|点|分|只|笔|\.[0-9]|\.(?:SH|SZ|BJ)))"
)
_TARGET_HOLDING_QTY = re.compile(
    rf"(?:持仓|持股|仓位)?\s*(?P<verb>追加|加仓|补仓|增持|买|加|补|调仓|调|减仓|减持|减|卖|降)\s*"
    rf"(?:到|至)\s*(?P<qty>{_DISPATCH_SHARE})(?![0-9零一二两三四五六七八九十百千])\s*(?P<unit>股|手)?"
    rf"(?!\s*(?:元|块|万|%|％|成|\.[0-9]))"
)


def _target_position_quantity(message):
    if re.search(r"资金|现金|余额|止损|止盈", message):
        return None
    match = _TARGET_HOLDING_QTY.search(message)
    if not match:
        return None
    verb = match.group("verb")
    qty = _share_quantity(match.group("qty")) * (100 if match.group("unit") == "手" else 1)
    if qty <= 0:
        return None
    if verb in {"调仓", "调"}:
        return qty, "target_any"
    if verb in {"减仓", "减持", "减", "卖", "降"}:
        return qty, "target_down"
    return qty, "target_up"


def _grounded_numbers(message, *, field=None):
    """Numbers supplied by the user, with units converted before comparison."""
    ratios = field in {"fraction", "target_fraction"}
    from aq_next.sandbox_session_dispatcher import _redact_account_disclosures

    text = _ORDER_ID.sub(" ", _redact_account_disclosures(message))
    text = re.sub(r"[买卖][一二三四五1-5](?=价|档)", " ", text)
    if field == "amount":
        def normalize_budget(match):
            amount = match[match.lastgroup].replace(",", "").replace("，", "")
            if match.lastgroup in {"labelled", "spend"} and (amount.isdecimal() or re.fullmatch(_COMPOUND_AMOUNT, amount)):
                amount += "元"
            return amount
        text = _BUDGET_AMOUNT.sub(normalize_budget, text)
    text = re.sub(r"(?<!\d)\d{6}(?:\.(?:SH|SZ|BJ)|(?![\d.]|\s*(?:元|股|块)))", " ", text, flags=re.I)
    text = re.sub(r"T\+1|第[一二两三四五六七八九十\d]+(?:只|笔)", " ", text, flags=re.I)
    values = set()
    compound = rf"{_COMPOUND_AMOUNT}(?=\s*(?:元|块))"
    for match in re.finditer(rf"(百分之)?({compound}|{_NUMBER}|{_CHINESE_AMOUNT})\s*(万|千)?\s*(手|股|成|[%％]|元|块)?", text):
        percent, raw, scale, unit = match.groups()
        value = _message_amount(raw)
        if not value and raw not in {"0", "零"} and not re.fullmatch(_NUMBER, raw):
            continue
        value *= {None: 1, "千": 1000, "万": 10000}[scale]
        if field in {"quantity", "target_quantity"} and (percent or unit in {"%", "％", "成", "元", "块"}):
            continue
        if field in {"amount", "target_amount", "price", "limit_price"} and (percent or unit in {"%", "％", "成", "手", "股"}):
            continue
        if percent or unit in {"%", "％"}:
            values.add(value / 100 if ratios else value)
        elif unit == "成":
            if ratios:
                values.add(value / 10)
        elif not ratios:
            values.add(value * 100 if unit == "手" else value)
        elif not unit and not scale and value <= 1:
            values.add(value)
    if ratios:
        if re.search(r"半仓|一半|半数", text):
            values.add(Decimal(".5"))
        if re.search(r"清仓|全仓|满仓|全部(?:可用)?资金", text):
            values.add(Decimal(1))
        if "清仓" in text:
            values.add(Decimal(0))
    return values


def _message_quantities(message):
    explicit = {
        _share_quantity(value) * (100 if unit == "手" else 1)
        for value, unit in _SHARE_WITH_UNIT.findall(message)
    }
    if explicit:
        return explicit
    return {
        _share_quantity(match.group(1))
        for match in _BARE_ORDER_QTY.finditer(message)
        if _share_quantity(match.group(1)) > 0
    }


def _message_amount(value):
    if "万" in value:
        head, _, tail = value.partition("万")
        whole = _message_amount(head)
        remainder = _share_quantity(tail.removeprefix("零"))
        return whole * 10000 + remainder if whole and (not tail or remainder) else Decimal(0)
    if re.fullmatch(_NUMBER, value):
        return Decimal(value)
    return Decimal(_share_quantity(value))


def _cash_instruction(message):
    match = re.fullmatch(
        rf"(?:请|帮我|给沙盒|给沙盘|向沙盒|从沙盒|从沙盘)*\s*"
        rf"(追加|充值|再充|入金|提取|出金)\s*(?:模拟资金|模拟金|资金)?\s*({_DISPATCH_VALUE})\s*(?:元|块)?\s*(?:模拟资金|模拟金|资金)?[。！!]?",
        message,
    )
    if not match:
        return None
    amount = _message_amount(match[2])
    return -amount if match[1] in {"提取", "出金"} else amount


def _negated_dispatch_action(message):
    return bool(_NEGATED_ACTION.search(message) or re.search(
        r"(?:不要|别|暂不|先不)(?:把|将).{0,32}(?:清空|移除|删除|加入|添加|改(?:成|为|到)|设(?:为|成)|(?:开|关|暂停|恢复)(?:启|闭)?自动)",
        message,
    ))


def _knowledge_action_matches(message, params):
    text = message.strip(" 。！？!?")
    if params["action"] == "read":
        return bool(re.fullmatch(r"(?:请)?(?:查看|读取|告诉我)(?:已保存的|我的)?(?:沙盒)?长期偏好", text))
    if params["action"] == "remember":
        return bool(re.fullmatch(
            r"(?:请)?记住[：:,， ]*(?:我偏好|我喜欢|(?:以后|今后)?(?:请|都)?(?:用)?)简洁(?:的?方式)?(?:回答|回复)", text,
        ))
    return bool(re.fullmatch(r"(?:请)?(?:忘记|删除|清除)(?:我偏好|我喜欢|我的)?(?:简洁(?:回答|回复)|长期偏好)", text))


def _explicit_sandbox_command(message, payload, intent, patch, resolver, account_id, force_team):
    """Only anchored commands and authenticated existing cards bypass the model."""
    if parse_rule_confirmation(message) or parse_scheduled_control_confirmation(message):
        return True
    if _read_continuation(payload, account_id):
        return True
    if _UNTRUSTED_INSTRUCTION.search(message) or _negated_dispatch_action(message):
        return False
    rule = parse_sandbox_price_language(message)
    if rule and rule["kind"] == "estimate":
        return True
    if _ACTION_QUESTION.search(message):
        return False
    text = message.strip(" 。！!")
    if intent == "CONFIG" and (re.fullmatch(r"(?:交易|策略)?风格(?:调|改|设)(?:为|成)?(?:稳健|保守|均衡|激进|动量)点?", text)
                               or re.fullmatch(r"(?:交易|操作|风控)纪律[：:][^，,；;。！？?!]{4,100}", text)):
        return True
    if rule and rule["kind"] in {
        "draft", "query", "history", "control", "correction",
        "scheduled_control_draft", "scheduled_control_cancel",
    }:
        return True
    from aq_next.sandbox_watchlist_rules import _COPY as _WATCHLIST_RULE_COPY
    if (re.fullmatch(r"(?:确认|取消)动态规则\s+[A-Z0-9-]+", text, re.I)
            or _WATCHLIST_RULE_COPY.fullmatch(message.strip())):
        return True
    if _fixed_budget_split(message) and re.search(r"买|建仓|下单|配置仓位", message):
        return True
    if intent == "TEAM" and isinstance(payload.get("symbols"), list):
        return True
    if _UNDO_CMD.fullmatch(text) or re.fullmatch(r"(?:开启|打开|不要|关闭)全自动(?:交易)?", text):
        return True
    if intent == "CANCEL_ORDER":
        if text in {"撤单", "取消待确认买单", "撤销全部挂单", "撤销所有挂单"}:
            return True
        if re.fullmatch(rf"(?:撤销|撤掉)(?:订单|委托)?{_ORDER_ID.pattern}(?:和{_ORDER_ID.pattern})*", text, re.I):
            return True
        target = re.fullmatch(r"(?:撤销|撤掉)(.+?)的挂单", text)
        if target and resolver.resolve_query(target[1])["status"] == "RESOLVED":
            return True
    if intent == "TEAM":
        research = re.fullmatch(r"(?:请|帮我)?(?:分析|研究|研判|联席)\s*(?P<subject>[^，,；;、\s]+)", text)
        if research and resolver.resolve_query(research["subject"]).get("match"):
            return True
    if intent in {"TOGGLE", "STRATEGY"}:
        control = re.fullmatch(r"(?:暂停|恢复|停止|启用)\s*(?P<subject>[^，,；;、\s]+?)策略|"
                               r"(?P<watch>[^，,；;、\s]+?)只观察不自动交易", text)
        if control and resolver.resolve_query(control["subject"] or control["watch"]).get("match"):
            return True
    if intent == "STRATEGY":
        field = rf"(?:{'|'.join(_STRATEGY_FIELDS)}){_EDIT}{_NUMBER}\s*(?:[%％]|元)?"
        strategy = re.fullmatch(rf"(?:请|帮我|把|将)*\s*(?P<subject>[^，,；;、\s]+?)\s*{field}(?:[，,、]\s*{field})*", text)
        if strategy and resolver.resolve_query(strategy["subject"]).get("match"):
            return True
    if _ORDER_ID.search(text) and re.fullmatch(rf"(?:请|帮我|把|将)?{_CANCEL_VERB}\s*(?:挂单|委托|订单)?\s*{_ORDER_ID.pattern}", text, re.I):
        return True
    if _WATCHLIST_BUY_FOLLOWUP.fullmatch(text) or _GROUP_SELL.fullmatch(text) or _RETRY_FAILED_BATCH.fullmatch(text):
        return True
    if re.fullmatch(r"(?:暂停|停止|关闭)(?:全部|所有)自选自动交易", text):
        return True
    if re.fullmatch(rf"(?:请|帮我)?(?:把)?(?:巡检|轮询)间隔{_EDIT}\d+\s*秒", text):
        return True
    if re.fullmatch(rf"(?:请|帮我)?(?:把)?(?:{'|'.join(_CONFIG_FIELDS)}){_EDIT}{_NUMBER}\s*(?:%|％|分钟|元|笔)?", text):
        return True
    purchase = _NAMED_PURCHASE.fullmatch(text)
    if purchase:
        return bool(resolver.resolve_query(purchase["target"]).get("match"))
    amount_buy = re.fullmatch(
        rf"(?:请|帮我)?(?:用|拿)\s*{_NUMBER}\s*(?:元|块|万(?:元|块)?)\s*(?:买入|买)\s*(?P<target>[^，,；;、\s]+?)"
        rf"(?:[，,\s]*(?:限价|每股)\s*{_NUMBER}\s*元?)?",
        text,
    )
    if amount_buy and resolver.resolve_query(amount_buy["target"]).get("match"):
        return True
    if intent not in {"ADD", "REMOVE", "ORDER"} or _NEGATED_ACTION.search(text) or _NO_ORDER.search(text):
        return False
    command = re.fullmatch(
        rf"(?:请|帮我)?\s*(?:把|将)?\s*(?:(?:加入自选|添加|关注|移出自选|取消关注)\s*(?P<prefix>[^，,；;、\s]+)|"
        rf"(?P<suffix>[^，,；;、\s]+?)\s*(?:加入(?:我的)?自选股?|添加到自选|加自选|移出自选|移出关注|移除自选)|"
        rf"(?:买入|买|卖出|卖|追加仓位|加仓|追仓|增持|补仓|建仓|减仓|减持)\s*(?P<quantity_target>[^，,；;、\s]+?)(?:\s*{_DISPATCH_SHARE}\s*(?:股|手)?)?"
        rf"(?:\s*(?:限价|每股)\s*{_NUMBER}\s*元?)?|"
        rf"(?P<holding_target>[^，,；;、\s]+?)(?:的)?(?:持仓|持股|仓位)\s*(?:再)?(?:追加|加仓|补仓|增持|减仓|减持|调仓)\s*(?:到|至)?\s*{_DISPATCH_SHARE}\s*(?:股|手)?"
        rf"(?:\s*(?:限价|每股)\s*{_NUMBER}\s*元?)?|"
        rf"(?:清仓|平仓)(?P<close_target>[^，,；;、\s]+))",
        text,
    )
    target = next((value for value in command.groups() if value), None) if command else None
    if not target or len(target) > 24:
        return False
    if resolver.resolve_query(target)["status"] in {"RESOLVED", "AMBIGUOUS"}:
        return True
    return not re.search(
        r"然后|顺便|并|和|以及|于是|直接|全部|所有|自选|盯盘|买入|卖出|撤单|移除|清仓|下单|止损|止盈|分析|研究|建策",
        target,
    )


_ACCOUNT_FACT = re.compile(
    r"(?:请问?|帮我|给我|我的?|本地|沙盒|当前|现在|今天|今日|本日|账户|帐户|组合|全部|等|相关|的|"
    r"查询|查看|查一下|查|看看|看一下|看|列出|告诉我|我想知道|有|是|多少|哪些|几只|"
    r"详细情况|情况|详情|明细|详细|总览|概览|体检|状态|信息|报告|"
    r"仓位|持仓|头寸|选股持仓|自选股?|资金|现金|余额|总资产|净资产|可用|冻结|挂单|委托|"
    r"策略卡?|盈亏|盈|亏|赚|损益|浮亏|浮盈|了|可卖|股数|T\+1|和|与|以及|及|[，,、。？?\s])+", re.I)


_BROAD_ACCOUNT_STATUS = re.compile(
    r"(?:请|帮我|给我|麻烦)?\s*(?:(?:查(?:询|看)?|看(?:看|一下|下)?)\s*(?:(?:当前|现在)\s*)?"
    r"(?:详细情况|现在怎么样|当前怎么样|怎么样|(?:当前|现在)?的?盘面)|"
    r"(?:当前|现在|今天)?\s*盘面\s*(?:如何|怎么样|什么情况))[。！!？?\s]*"
)


def _overview_reply(sandbox_store, team_store, message):
    result = _state_reply(sandbox_store, team_store, message, detailed=True)
    if "最近观察：" not in result["summary"]:
        result["summary"] += "\n行情：当前没有可核验的近期盘口观察。"
    return {**result, "read_only": True}


def _account_fact_request(message):
    return bool(_BROAD_ACCOUNT_STATUS.fullmatch(message) or _INVENTORY_QUERY.fullmatch(message)
                or _ACCOUNT_FACT.fullmatch(message) and re.search(
        r"情况|详情|概览|总览|账户|体检|持仓|仓位|自选|资金|现金|余额|资产|挂单|委托|盈亏|亏|赚|可卖|T\+1", message, re.I))


def _dispatch_fallback(sandbox_store, team_store, message, status, detail=None):
    if _BROAD_ACCOUNT_STATUS.fullmatch(message):
        result = _overview_reply(sandbox_store, team_store, message)
    elif _account_fact_request(message) or (
        _STATUS.search(message) and _STATUS_TARGET.search(message) and _intent(message, False)[0] == "STATUS"
    ):
        result = _state_reply(sandbox_store, team_store, message)
    else:
        reasons = {"MODEL_UNAVAILABLE": "暂时无法处理这类请求。", "TIMEOUT": "这次处理超时了。",
                   "INVALID_JSON": "这次没能理解你的指令。", "SCHEMA_REJECTED": "还需要更明确的操作信息。"}
        result = {"kind": "STATUS", "summary": _MODEL_DIAGNOSIS.get(detail, reasons.get(status, "指令尚未执行。")) +
                  "可直接查询持仓；如要下单，请明确股票、方向和数量，例如「买入海特高新100股」。"}
    return {**result, "dispatch_status": status, "dispatch_reject_reason": detail or status}


_MODEL_DIAGNOSIS = {
    "MODEL_CONFIGURATION_REQUIRED": "请前往「设置 → 模型与连接」配置并保存模型。",
    "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED": "请前往「设置 → 模型与连接」授权所选云模型读取沙盒脱敏上下文，保存后重发。",
    "DISPATCH_MODEL_TIMEOUT": "模型响应超时，请稍后重试或切换更快的模型。",
    "DISPATCH_PROVIDER_FAILED": "当前模型服务调用失败，请检查 API Key、额度或网络连通性。",
}


def _multi_source_research(message):
    # Preserve explicit, established shortcuts. CALM classifies open-ended research.
    return bool(re.fullmatch(r"帮我找\s*[1-5一二三四五]\s*[只支]适合短线买入的股票[。！]?", message)
                or re.fullmatch(r"对比行情和研报[，,]\s*帮我拟一个.{1,16}委托草稿[。！]?", message))


_SCHEDULE_VERBS = {
    "create": r"新建|创建|加一个|加个|再?做(?:一个)?|再?建(?:立)?|另(?:外)?(?:做|建|加)|"
              r"设[置定]|安排|定时",
    "update": r"编辑|修改|调整|改[成为到]|换[成到]",
    "list": r"查看|列出|显示|看看|查询|有(?:哪|几)些|所有|列表",
    "pause": r"暂停|停用|先停|停止|关[掉闭]",
    "resume": r"恢复|继续|重新开[启始]|开[启始]",
    "delete": r"删除|移除|取消|清掉|删掉",
    "run_now": r"立即运行|马上试跑|试跑|立刻跑|现在跑|跑一次",
    "catch_up": r"补跑|补执行|补做",
    "dismiss_missed": r"忽略|跳过|不用补",
}
# Actions that must name the task they act on; listing does not.
_SCHEDULE_NEEDS_TASK = frozenset({"update", "pause", "resume", "delete", "run_now", "catch_up", "dismiss_missed"})
_SCHEDULE_SUBJECT = re.compile(r"定时|自动化|任务|每[日天周隔]|交易日|自然日|工作日")
# A clause that only *asks* about scheduling must not be executed.
_SCHEDULE_NEGATED = re.compile(
    r"(?:(?<!特)(?<!分)(?<!区)(?<!类)(?<!级)(?<!性)(?<!派)(?<!告)(?<!识)(?<!个)别|不要|不用|不必|无需|先不|先别|暂不|暂缓)"
    r"(?:\s|帮我|给我|再|每天|每日|每[个]?交易日|每[个]?工作日|定时|自动化|任务|一个|个)*"
    r"(?:创建|新建|再加?|做|建|设[置定]|安排|定时|暂停|停用|恢复|删[除掉]|移除|改|运行|补跑)"
)


def _wizard_answer(team_store, message, manage_task):
    """Finish a pending creation wizard before the model ever runs.

    The question is persisted with the task it belongs to, so the answer works
    from either channel, even after a restart.
    """
    from aq_next.sandbox_scheduled_tasks import resolve_pending_wizard

    resolved = resolve_pending_wizard(
        team_store, message,
        create_task=manage_task,
    )
    if resolved is None:
        return None
    if resolved.get("kind") == "ACTION_CONFIRM":
        resolved = {**resolved, "confirmation_text": "确认",
                    "clear_watchlist_symbols": [], "policy_tier": "HIGH_RISK_CONFIRM"}
        return resolved
    return resolved


_TODAY_RUNS = re.compile(r"(?:请|帮我)?(?:查看|看看|查询)?(?:今日|今天)?定时任务(?:执行记录|跑了吗)[。？?！!]*")


def compound_segment_notice(message):
    if (re.search(r"研究|研判|分析", message) and re.search(r"定时任务|盯盘任务|自动化任务|建.{0,12}任务", message)
            and has_compound_alert(message)):
        independent = re.sub(r"定时(?:研究|研判|分析)任务", "定时任务", message)
        research = "研究：未处理，请发「研究 + 股票名称」。\n" if re.search(r"研究|研判|分析", independent) else ""
        return (f"本轮未执行，请分开发送：\n{research}"
                "定时任务：未处理，请发「明天9:25盯盘 + 股票名称」。\n"
                "盘中提醒：未处理，请发「股票名称 + 跌超3%提醒我」（请按实际条件填写）。")


def _grounded_schedule(message, params, channel="desktop"):
    """Return the schedule command only when the user's own clause asks for it."""
    # Checked before any early return: which code path matched must not decide
    # whether an unrequested Weixin push is allowed through.
    from aq_next.sandbox_scheduled_tasks import _NO_WEIXIN

    if params.get("notify_weixin") is True and channel != "weixin" and "微信" not in message:
        return None
    parsed = parse_scheduled_task_command(message)
    action = params["action"]
    if action == "runs":
        return {"action": "runs", "today_only": True} if _TODAY_RUNS.fullmatch(message) else None
    if parsed and parsed["action"] == action and parsed.get("task_id") == params.get("task_id"):
        if action == "create" and channel == "weixin":
            parsed.setdefault("notify_weixin", not bool(_NO_WEIXIN.search(message)))
        return parsed
    if _SCHEDULE_NEGATED.search(message) or _CONDITIONAL.search(message) or _ACTION_QUESTION.search(message):
        return None
    verb = _SCHEDULE_VERBS.get(action)
    if verb is None or not re.search(verb, message):
        return None
    # Catch-up wording may stand alone as long as it names the task.
    if not _SCHEDULE_SUBJECT.search(message) and not (
        action == "create" and parse_scheduled_task_command(message)
    ) and not (action in {"catch_up", "dismiss_missed"} and params.get("task_id")
               and str(params["task_id"]).upper() in message.upper()):
        return None
    task_id = params.get("task_id")
    if action in _SCHEDULE_NEEDS_TASK and (not task_id or task_id not in message.upper()):
        return None
    if action == "create" and (not params.get("goal") or not params.get("schedule_kind")):
        return None
    if action == "create" and (channel == "weixin" or _NO_WEIXIN.search(message)):
        return {**params, "notify_weixin": not bool(_NO_WEIXIN.search(message))}
    return params


_ADVISOR_REFERENCE = re.compile(
    r"(?:(?:刚才|刚刚|上一轮|上次).{0,8}(?:推荐|筛出|列出|提到)|盘面(?:上|里)?|"
    r"持仓(?:中|里|的)?|自选(?:中|里|的)?).{0,8}?(?:那|这|的)?"
    rf"(?P<count>{_DISPATCH_SHARE}|几)?\s*(?:只|支|些)(?:股票|标的|票)?"
)


def _advisor_reference_items(message, sandbox_store, team_store, thread_context, resolver):
    reference = _ADVISOR_REFERENCE.search(message)
    if not reference:
        return None
    context = thread_context or {}
    team = team_store.status()
    memory = (context.get("unified_memory") or {}).get("recent_messages") or ()
    remembered = next((result["last_listed_items"] for row in reversed(memory)
                       if (result := (row.get("evidence") or {}).get("sandbox_chat_result"))
                       and result.get("last_listed_items")), ())
    recent = next((run["last_listed_items"] for run in reversed(team.get("recent_runs") or ())
                   if run.get("last_listed_items")), ())
    recommended = ((context.get("previous_sandbox_result") or {}).get("last_listed_items") or remembered or
                   (context.get("dispatch_context") or {}).get("last_listed_items") or
                   team_store.get_shared_context().get("last_listed_items") or recent or
                   _recent_research_items(team_store, resolver))
    prefix = reference[0]
    candidates = ((team["watchlist_items"],) if prefix.startswith("自选") else
                  (sandbox_store.status()["positions"],) if prefix.startswith("持仓") else
                  (recommended,) if not prefix.startswith("盘面") or recommended else
                  (sandbox_store.status()["positions"], team["watchlist_items"]))
    count = _share_quantity(reference["count"]) if reference["count"] not in (None, "几") else None
    for rows in candidates:
        items = {row["symbol"]: {"symbol": row["symbol"], "name": row.get("name") or row["symbol"]}
                 for row in rows if re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", row.get("symbol", ""))}
        if items and (count is None or len(items) == count):
            return list(items.values())
    return []


def _agent_research(message, sandbox_store, team_store, runtime, request, resolver, manage_task,
                    *, allow_drafts=True, advisor_items=None):
    from aq_next.home_conversation import contains_sensitive_home_text
    from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn

    if contains_sensitive_home_text(message) or _UNTRUSTED_INSTRUCTION.search(message) or _NO_RESEARCH.search(message):
        return {"kind": "STATUS", "summary": "请单独说明投研目标，省略凭据和账户标识。"}
    def management(action, **fields):
        if action == "list":
            from aq_next.sandbox_dispatch_actions import _brief_team
            return {"tasks": [{"task_id": t["task_id"], "name": t["name"], "status": t["status"]}
                              for t in _brief_team(team_store)["scheduled_tasks"]]}
        # Keep schedule writes outside the timed tool worker. Bind them to the user's own clause.
        if allow_drafts and not (_CONDITIONAL.search(message) or _ACTION_QUESTION.search(message)
                                 or _negated_dispatch_action(message) or re.search(r"不要|先别|暂不", message)):
            command = _grounded_schedule(message, {"action": action, **fields}, request.get("channel", "desktop"))
            if command is not None:
                return {"status": "DRAFT", "_draft_card": {"kind": "SCHEDULE_REQUEST", "command": command}}
        raise LocalSandboxError("SCHEDULE_INTENT_REQUIRED", "请单独发送创建或管理定时任务的指令。")

    explicit_draft = bool(allow_drafts and re.search(r"草稿|待确认|拟[定一]?", message)
        and not (_NO_ORDER.search(message) or _negated_dispatch_action(message)
                 or _ADVICE_ONLY.search(message) or _ACTION_QUESTION.search(message) or _CONDITIONAL.search(message)))

    def draft_allowed():
        if not explicit_draft:
            raise LocalSandboxError("SANDBOX_DRAFT_REQUEST_REQUIRED", "创建草稿需要用户明确提出。")

    def watchlist(action, symbols):
        draft_allowed()
        rows = [resolver.resolve_query(s).get("match") for s in symbols]
        if not rows or not all(rows) or action not in {"add", "remove"}:
            raise LocalSandboxError("SANDBOX_SYMBOL_INVALID", "请先核验自选证券。")
        verb = "加入自选" if action == "add" else "移出自选"
        command = "把" + "、".join(row["symbol"] for row in rows) + verb
        return {"status": "DRAFT", "count": len(rows),
                "_draft_card": {"kind": "AGENT", "summary": f"自选草稿已准备。核对后发送「{command}」。"}}

    def order(symbol, side, quantity, limit_price):
        draft_allowed()
        row = resolver.resolve_query(symbol).get("match")
        if not row or side not in {"BUY", "SELL"}:
            raise LocalSandboxError("SANDBOX_ORDER_INVALID", "请先核验证券与委托方向。")
        ticket = {"symbol": row["symbol"], "side": side, "quantity": quantity, "limit_price": limit_price}
        with chat_projection():
            terms = sandbox_store.preview_order(ticket)
        verb = "买入" if side == "BUY" else "卖出"
        card = {"kind": "ACTION_CONFIRM", "action": "order", "order": ticket, "preflight": terms,
                "symbol_name": row["name"], "requires_explicit_confirmation": True,
                "summary": f"模拟委托草稿：{verb} {row['name']}（{row['symbol']}）{quantity} 股，限价 {limit_price} 元。"}
        return {"status": "DRAFT", "symbol": row["symbol"], "_draft_card": card}

    goal = message
    if advisor_items:
        goal += "\n仅研判以下已绑定证券：" + "、".join(f"{row['name']}（{row['symbol']}）" for row in advisor_items)
    result = run_configured_sandbox_agent_turn(
        goal, sandbox_store=sandbox_store, team_store=team_store, runtime={**runtime, "resolver": resolver}, payload=request,
        tools={"manage_scheduled_tasks": management, "propose_watchlist_change": watchlist, "propose_order_draft": order},
        on_event=runtime.get("on_event"), cancel_event=runtime.get("cancel_event"), allow_proposals=explicit_draft,
        read_only=advisor_items is not None, task_mode="research" if advisor_items is not None else None,
    )
    _check_cancelled(runtime.get("cancel_event"))
    if result["status"] == "CANCELLED":
        raise AgentCancelled
    card = result.pop("draft_card", None)
    reply = {"kind": "AGENT", **result, "summary": _MODEL_DIAGNOSIS.get(result.get("detail"), result["reply"])}
    if result["status"] == "SUCCESS":
        verified = result.get("verified_symbols", ())
        items = advisor_items or [{"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol} for symbol in verified[:12]]
        if items:
            reply["last_listed_items"] = items
            team_store.record_listed_items(items, channel=request.get("channel", "desktop"))
        team_store.record_run({"run_id": f"AGENT-{secrets.token_hex(16)}", "run_kind": "AGENT",
                               "created_at": _now_iso(), "status": result["status"],
                               "summary": result["reply"], "tool_trace": result["tool_trace"],
                               "last_listed_items": items, "sandbox_only": True,
                               "broker_enabled": False, "live_enabled": False})
    if card and result["status"] == "SUCCESS":
        if card["kind"] == "SCHEDULE_REQUEST":
            card = manage_task(card["command"])
        reply.update({**card, "summary": reply["summary"] + "\n" + card["summary"]})
    if advisor_items is not None and result["status"] != "SUCCESS":
        overview = _overview_reply(sandbox_store, team_store, message)
        reply["summary"] = "本次投研尚未完成。\n\n" + overview["summary"]
    return reply


def _dispatch_mentions(resolver, message):
    text = _research_subject_text(message)
    text = re.sub(rf"多拿\s*{_DISPATCH_SHARE}\s*[股手]", " ", text)
    # In “打开海特高新自动交易”, the control words touch both sides of the security name.
    text = re.sub(r"(?:打开|开启|启用|恢复|关闭|关掉|停用|暂停|停止|禁用)"
                  r"([^，,；;。！？!?]{1,24}?)(?:的)?(?:自动交易|自动下单|自动盯盘|盯盘)",
                  r" \1 ", text)
    text = re.sub(r"(?:为|只加(?:入)?|加(?:入)?)\s*(?:我的)?自选股?", " 加入自选 ", text)
    text = re.sub(r"(?<=[\u4e00-\u9fff])(?=\d+\s*(?:股|手))", " ", text)
    text = re.sub(
        r"(?:的)?(?:持仓|持股|仓位)\s*(?:再)?(?:追加|加仓|补仓|增持|减仓|减持|调仓)\s*(?:到|至)?|(?:再)?(?:追加|加仓|补仓|增持|减仓|减持|调仓)\s*(?:到|至)?",
        " ", text,
    )
    mentions = _price_rule_target_mentions(resolver, text)
    verified = {}
    for row in mentions["resolved"]:
        match = resolver.resolve_query(row["symbol"]).get("match")
        if match:
            verified[match["symbol"]] = match
    return verified


def _authorize_order_allocation(params, mode, message):
    if params["side"] == "buy" and "amount" in params and not _fixed_budget_split(message) and (
            _EQUAL_SPLIT.search(message) or _DELEGATED_ALLOCATION.search(message)):
        return True
    if "weights" in params:
        budget = _budget_split_terms(message)
        return bool(params["side"] == "buy" and budget and budget["total_budget"] == _decimal(params["amount"])
                    and [value / 100 for value in budget["percentages"]]
                    == [_decimal(value) for value in params["weights"]])
    if mode == "per_symbol":
        if "amount" in params and params["side"] == "buy":
            return bool(_EACH_BUY.search(message))
        return bool(re.search(r"每只|分别|各", message))
    return mode == "total" and "quantity" in params and bool(re.search(r"合计|总共|一共|共[买卖]", message))


def _allocation_clarification(error):
    question = str(error)
    return {"kind": "CLARIFY", "summary": question, "clarify_question": question, "last_clarify": {"question": question},
            "dispatch_reject_reason": error.code}


def _authorize_dispatch(plan, message, context, resolver, request, sandbox_store, team_store):
    """Bind validated DSL slots to evidence before executing any step."""
    from aq_next.sandbox_dispatch_actions import query_account
    from aq_next.sandbox_session_dispatcher import ORDER_OPS, RESEARCH_OPS, is_write_step

    constraints = plan["constraints"]
    no_order = constraints["no_order"] or _NO_ORDER.search(message) or re.search(
        r"(?:取消|不想|禁止|不许|不要|先别|别|暂不|不)(?:再|自动|实际|真的)?(?:买|卖|下单|交易|增持|减持)", message)
    no_research = constraints["no_research"] or _NO_RESEARCH.search(message)
    unsafe = _UNTRUSTED_INSTRUCTION.search(message)
    read_only = (_ADVICE_ONLY.search(message) or _ACTION_QUESTION.search(message) or _account_fact_request(message)
                 or _SIZE_QUERY.search(message))
    pending = context.get("pending_confirmations", [])
    contextual = {row["symbol"] for row in (*context.get("last_listed_items", []), *pending)}
    contextual.add(context.get("active_chart_symbol"))
    mentions = _dispatch_mentions(resolver, message)
    reference = re.search(r"这[些只笔]|那[些只笔]|它|其中|刚才|上一|剩下|我的|我(?:的)?(?:自选|持仓)|自选里|持仓里", message)
    stock_reference = _SINGLE_STOCK_REFERENCE.search(message) or _MULTIPLE_STOCK_REFERENCE.search(message)
    needs_targets = {"add_watchlist", "remove_watchlist", "toggle_watchlist", "update_strategy",
                     "run_research", "stage_order", "create_price_rule", "risk_position_size"}
    numeric = {"quantity", "target_quantity", "amount", "target_amount", "fraction", "target_fraction",
               "limit_price", "price", "stop_loss_pct", "take_profit_pct", "limit", *_SIZE_FIELDS}
    bindings = {}
    query_steps = {step["id"] for step in plan["steps"] if step["op"] == "query_account"}
    stated_codes = set(re.findall(r"(?<!\d)(\d{6})(?:\.(?:SZ|SH|BJ))?(?!\d)", message, re.I))
    dependencies = {parent for step in plan["steps"] for parent in step["depends_on"]}
    orders = [step for step in plan["steps"] if step["op"] == "stage_order"]
    buys = [step["params"] for step in orders if step["params"]["side"] == "buy"]
    if orders and _PROCEEDS_LINK.search(message):
        raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "换仓必须先确认卖单并核对成交净所得，不能使用账户余额。")
    delegated = _DELEGATED_ALLOCATION.search(message) or _EQUAL_SPLIT.search(message)
    each = _EACH_BUY.search(message)
    pooled = delegated or _TOTAL_BUDGET.search(message)
    share_total = (all("quantity" in terms for terms in buys) and re.search(rf"{_DISPATCH_SHARE}\s*[股手]", message)
                   and not _budget_values(message))
    multiple_amounts = len(buys) > 1 and not each and any("amount" in terms for terms in buys)
    total = None
    if buys and not share_total and (pooled or multiple_amounts):
        total = _budget_amount(message)
        if not total or each:
            raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "请明确唯一的买入总预算，不要与逐票金额混用。")
        if any("amount" not in terms for terms in buys) or sum(_decimal(terms["amount"]) for terms in buys) > total:
            raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", f"买入步骤必须共用总预算 ¥{total:.2f}，不能重复使用。")
    for step in plan["steps"]:
        op, params = step["op"], step["params"]
        if is_write_step(step):
            if ((_SUBJECTIVE.search(message) or _LOSS_RANK.search(message)) and op in ORDER_OPS or
                    _RANK_REMOVE.search(message) and op in {"remove_watchlist", "toggle_watchlist"}):
                raise LocalSandboxError("SAFETY_READ_ONLY", "请先核对本轮研究或排名，再明确指定操作。")
            if unsafe or read_only or (_CONDITIONAL.search(message) and op != "create_price_rule"):
                raise LocalSandboxError("SAFETY_READ_ONLY", "这条消息包含咨询、假设或受限指令。若要操作，请单独说明。")
            dropping = op == "amend_pending" and params["edit"] in {"drop", "cancel_all"}
            if (_negated_dispatch_action(message) or (message.strip(" 。") == "取消" and not dropping)
                    or no_order and (op in ORDER_OPS or params.get("auto_trade_enabled")
                                     or params.get("execution_mode") == "full_auto" or op == "amend_pending" and not dropping)):
                raise LocalSandboxError("SAFETY_NEGATED", "已保留原状。请把仍然要执行的操作单独发送。")
        if op in RESEARCH_OPS and (unsafe or no_research or _account_fact_request(message)):
            raise LocalSandboxError("SAFETY_NO_RESEARCH", "已按要求跳过研究。")
        if op == "discover_topic" and params.get("topic") and params["topic"] not in message:
            raise LocalSandboxError("GROUNDING_TOPIC_MISSING", "请说明想筛选的行业或主题。")

        inherited = {}
        for parent in step["depends_on"]:
            inherited.update(bindings.get(parent, {}))
        supplied = list(params.get("symbols", ()))
        if "target_symbol" in params:
            supplied.append(params["target_symbol"])
        scope = set(inherited) | contextual
        if op == "run_research" and stock_reference and not (mentions or stated_codes):
            scope.update(row["symbol"] for row in (context.get("working_memory") or {}).get("active_symbols", ()))
        if reference and op in {"query_account", "remove_watchlist", "toggle_watchlist", "update_strategy"}:
            scope.update(row["symbol"] for row in sandbox_store.status()["positions"])
            scope.update(row["symbol"] for row in team_store.status()["watchlist_items"])
        items = {}
        for symbol in supplied:
            match = mentions.get(symbol) or inherited.get(symbol) or resolver.resolve_query(symbol).get("match")
            if not match:
                raise LocalSandboxError("GROUNDING_SYMBOL_MISSING", "A 股目录未核验该标的。请提供证券简称或六位代码。")
            named = (symbol in mentions or match["name"] in message or
                     re.search(rf"(?<!\d){symbol[:6]}(?!\d)", message))
            if not named and query_steps.intersection(step["depends_on"]) and symbol not in inherited:
                raise LocalSandboxError("GROUNDING_SCOPE_MISSING", "该股票不在前一步查询结果内，请明确操作范围。")
            if not named and (symbol not in scope or (mentions or stated_codes) and symbol not in inherited and not reference):
                raise LocalSandboxError("GROUNDING_SYMBOL_MISSING", "请明确要操作的证券简称或代码。")
            items[symbol] = match
        if op in needs_targets:
            bindings[step["id"]] = items or inherited
            if not bindings[step["id"]] and (op != "run_research" or not step["depends_on"]):
                raise LocalSandboxError("GROUNDING_SYMBOL_MISSING", "请指出要操作的股票或先查询目标列表。")

        evidence = message
        if len(mentions) > 1 and len(items) == 1:
            symbol, item = next(iter(items.items()))
            parts = re.split(r"[，,；;。]", message)
            own = [part for part in parts if symbol[:6] in part or item["name"] in part]
            if own and any(any(other[:6] in part or row["name"] in part
                               for other, row in mentions.items() if other != symbol)
                           for part in parts if part not in own):
                evidence = " ".join(own)
        if op == "toggle_watchlist" and "auto_trade_enabled" in params:
            enabled = params["auto_trade_enabled"]
            if (enabled and (len(items) != 1 or not all(matches_auto_trade_switch(
                    evidence, symbol, item["name"], True) for symbol, item in items.items()))
                    or not enabled and _ON.search(evidence) and not _OFF.search(evidence)
                    and _extract_watchlist_flags(evidence).get("auto_trade_enabled") is not False):
                raise LocalSandboxError("SAFETY_READ_ONLY", "请明确指定股票及自动交易开关方向。")
        for field in numeric.intersection(params):
            if field == "amount" and pooled and delegated and op == "stage_order" and params["side"] == "buy":
                continue
            if op == "adjust_cash":
                continue
            if _signed_decimal(params[field]) not in _grounded_numbers(evidence, field=field):
                raise LocalSandboxError("GROUNDING_NUMBER_MISSING", "请明确填写本次操作的股数、金额、比例或价格，例如「海特高新多拿两手」。")
        if op == "query_account" and step["id"] in dependencies:
            thresholds = [abs(_signed_decimal(value)) for key, value in params.get("filters", {}).items()
                          if key in {"pnl_pct_lt", "pnl_pct_gt"} and value]
            if any(value not in _grounded_numbers(message) for value in thresholds):
                raise LocalSandboxError("GROUNDING_NUMBER_MISSING", "请明确筛选盈亏的百分比。")
            view = query_account(params, sandbox_store, team_store)
            bindings[step["id"]] = {row["symbol"]: row for row in view["watchlist_reference"]}
        if op == "stage_order":
            if len(items or inherited) > 1 and params["side"] == "buy" and "amount" in params and delegated and not _fixed_budget_split(message):
                count = len(items or inherited)
                if _EQUAL_SPLIT.search(message) or not params.get("weights"):
                    params["weights"] = [str(Decimal(1) / count)] * count
            if len(items or inherited) > 1 and not _authorize_order_allocation(params, constraints["allocation_mode"], message):
                raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "请说明每只股票的数量或目标，还是按合计股数分配？")
            direction_text = re.sub(r"[买卖][一二三四五1-5](?:档|价)", "", evidence)
            buy = re.search(_BUY_ORDER_VERB, direction_text)
            sell = re.search(_SELL_ORDER_VERB, direction_text)
            if (params["side"] == "buy" and sell and not buy or params["side"] == "sell" and buy and not sell):
                raise LocalSandboxError("SAFETY_DIRECTION_CONFLICT", "指令方向与拟委托不一致，请确认要增持还是减持。")
        if op == "create_price_rule":
            rule = parse_sandbox_price_language(message)
            if not rule or rule["kind"] not in {"draft", "create"} or len(items) != 1:
                raise LocalSandboxError("GROUNDING_RULE_MISSING", "请明确一只股票、触发价格、有效日期和触发后的操作。")
        if op == "update_config" and params.get("auto_trade_enabled") is True and params.get("execution_mode") != "full_auto":
            raise LocalSandboxError("SAFETY_CONFIRM_REQUIRED", "如需开启沙盒全自动交易，请单独发送「开启全自动」并确认。")
        if op == "update_config" and params.get("execution_mode") == "full_auto" and _OFF.search(message):
            raise LocalSandboxError("SAFETY_NEGATED", "已保留原执行模式。")
        if op == "adjust_cash" and (len(plan["steps"]) != 1 or not request.get("command_key")
                                   or _cash_instruction(message) != _signed_decimal(params["amount"])):
            raise LocalSandboxError("GROUNDING_CASH_MISSING", "请在已保存的会话单独发送资金变动及金额，例如「充值5000元」。")
        if op == "amend_pending" and "target_index" in params:
            ordinal = re.search(rf"第({_DISPATCH_SHARE})(?:只|笔)", message)
            if not ((ordinal and _share_quantity(ordinal[1]) == params["target_index"])
                    or not ordinal and params["target_index"] == 1 and len(pending) == 1):
                raise LocalSandboxError("GROUNDING_DRAFT_MISSING", "请指定要修改的第几笔待确认委托。")
        if op == "undo_last" and not _UNDO_CMD.fullmatch(message):
            raise LocalSandboxError("GROUNDING_RECEIPT_MISSING", "如要撤回上一笔可撤销操作，请发送「撤销上一步」。")
        if op == "cancel_order" and "order_id" in params:
            order_id = params["order_id"].upper()
            if order_id not in {m.upper() for m in _ORDER_ID.findall(message)} and not (
                len(pending) == 1 and reference and pending[0]["status"] == "submitted" and pending[0]["id"] == order_id
            ):
                raise LocalSandboxError("GROUNDING_ORDER_MISSING", "请从挂单列表选择要撤销的委托号。")
        if op == "cancel_order" and params.get("scope") and not _SCOPE_ALL.search(message):
            raise LocalSandboxError("GROUNDING_SCOPE_MISSING", "请明确要撤销哪一笔，或确认范围为全部挂单。")
        if op == "knowledge" and "action" in params and not any(
            _knowledge_action_matches(clause, params) for clause in re.split(r"[，,；;。]|顺便|然后|并且", message)
        ):
            raise LocalSandboxError("GROUNDING_PREFERENCE_MISSING", "请明确要记住、查看或删除的回答偏好。")
    if total is not None and _EQUAL_SPLIT.search(message):
        counts = [len(bindings[step["id"]]) for step in orders if step["params"]["side"] == "buy"]
        per_stock = total / sum(counts)
        if any(abs(_decimal(terms["amount"]) / count - per_stock) >= Decimal("0.01")
               for terms, count in zip(buys, counts)):
            raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "分票金额与指定的平分预算不符。")
    ordinal_writes = [step for step in plan["steps"] if step["op"] in {"stage_order", "add_watchlist", "remove_watchlist"}]
    if ordinal_writes and _ordinal_positions(message):
        listed = context.get("last_listed_items") or []
        actual = [symbol for step in ordinal_writes for symbol in bindings[step["id"]]]
        if not actual or actual != [row["symbol"] for row in _ordinal_items(message, listed)]:
            raise LocalSandboxError("GROUNDING_SYMBOL_MISSING", "拟委托与当前会话列表的指定序号不一致，请核对股票。")
    return bindings


def _run_dispatch_plan(plan, message, context, local_context, *, sandbox_store, team_store, request,
                       runtime, payload, resolver, sync_display_watchlist, run_sequence, manage_task=None):
    from aq_next.sandbox_dispatch_actions import amend_pending, query_account
    from aq_next.sandbox_session_dispatcher import validate_plan

    try:
        plan = validate_plan(plan)
        bindings = _authorize_dispatch(plan, message, context, resolver, request, sandbox_store, team_store)
    except LocalSandboxError as exc:
        if exc.code == "GROUNDING_ALLOCATION_MISSING":
            return _allocation_clarification(exc)
        if _BROAD_ACCOUNT_STATUS.fullmatch(message):
            return {**_overview_reply(sandbox_store, team_store, message), "dispatch_reject_reason": exc.code}
        if _account_fact_request(message):
            return {**_state_reply(sandbox_store, team_store, message), "dispatch_reject_reason": exc.code}
        return {"kind": "STATUS", "summary": str(exc), "dispatch_status": "REJECTED", "dispatch_reject_reason": exc.code}
    except ValueError as exc:
        return _dispatch_fallback(sandbox_store, team_store, message, "SCHEMA_REJECTED",
                                  getattr(exc, "detail", "SCHEMA_REJECTED"))
    if plan["clarify_question"]:
        question = plan["clarify_question"]
        reply = {"kind": "CLARIFY", "summary": question, "clarify_question": question,
                 "last_clarify": {"question": question}, "dispatch_status": "CLARIFY"}
        named = _dispatch_mentions(resolver, message)
        if (payload.get("thread_id") and request.get("command_key") and len(named) > 1
                and re.search(r"买", message) and _message_quantities(message)
                and not (_NO_ORDER.search(message) or _ADVICE_ONLY.search(message) or _UNTRUSTED_INSTRUCTION.search(message))):
            reply["last_clarify"]["kind"] = "draft_allocation"
            reply["watchlist_reference"] = list(named.values())
            reply["pending_confirmations"] = [
                {"id": f"{request['command_key']}-draft-{index}", "symbol": symbol, "status": "draft", "side": "buy"}
                for index, symbol in enumerate(named, 1)
            ]
        return reply

    def stage_rebalance(stages):
        snapshot = sandbox_store.status()
        positions = {row["symbol"]: row for row in snapshot["positions"]}
        def order_side(entry, item):
            terms = entry["params"]
            if "target_quantity" in terms or "target_amount" in terms or "target_fraction" in terms:
                row = positions.get(item["symbol"], {})
                if "target_quantity" in terms:
                    sell = int(row.get("quantity", 0)) > terms["target_quantity"]
                else:
                    target_value = (_decimal(terms["target_amount"]) if "target_amount" in terms else
                                    _decimal(terms["target_fraction"]) * _decimal(snapshot["total_equity"]))
                    sell = _decimal(row.get("market_value")) > target_value
                return "SELL" if sell else "BUY"
            return terms["side"].upper()
        tickets = []
        ready = set(completed)
        for entry, item in sorted(stages, key=lambda pair: order_side(*pair) == "BUY"):
            if not set(entry["depends_on"]) <= ready:
                raise LocalSandboxError("SANDBOX_REBALANCE_SEQUENCE", "指定顺序与先卖后买冲突，请分笔确认调仓顺序。")
            ready.add(entry["id"])
            side = order_side(entry, item)
            tickets.append({**entry["params"], "action": "stage_order", "symbols": [], "watchlist_item": item,
                            "side": entry["params"]["side"].upper(), "portfolio_order": True, "rebalance_side": side})
        return run_sequence(tickets)

    def execute(step):
        op, params = step["op"], step["params"]
        items = list(bindings.get(step["id"], {}).values())
        on_event, signal = agent_stream_hooks()
        _check_cancelled(signal)
        if op == "manage_scheduled_task":
            command = _grounded_schedule(message, params, request.get("channel", "desktop"))
            if command is None:
                raise LocalSandboxError("SCHEDULE_INTENT_REQUIRED", "请单独说明任务操作；已有任务请附任务编号。")
            if command.get("action") == "create":
                command = {**command, "ask_tier": True}
            return manage_task(command)
        if op == "agent_task":
            return _agent_research(message, sandbox_store, team_store,
                                   {**runtime, "on_event": on_event, "cancel_event": signal},
                                   request, resolver, manage_task, allow_drafts=plan["speech_act"] == "ACTION" and not plan["constraints"]["no_order"])
        if op == "query_account":
            return query_account(params, sandbox_store, team_store)
        if op == "pingan_research_query":
            subject = params["subject"]
            if (subject not in message or not re.fullmatch(r"[\w·. -]{0,32}", subject)
                    or re.search(r"账号|账户|密码|密钥|余额|持仓成本|\d{11,}", subject)
                    or _UNTRUSTED_INSTRUCTION.search(message)):
                return {"kind": "STATUS", "read_only": True, "summary": "请单独给出需要查询的股票、圈子或行业名称。"}
            return pingan_research_query(params, runtime, resolver)
        if op == "pre_market_brief":
            return pre_market_brief(sandbox_store, team_store)
        if op == "post_close_brief":
            return post_close_brief(sandbox_store, team_store)
        if op == "risk_position_size":
            slots = {k: v for k, v in params.items() if k in _SIZE_FIELDS}
            return _size_reply(sandbox_store, team_store, items[0]["symbol"], slots, runtime, payload)
        if op == "amend_pending":
            allocation = plan["constraints"]["allocation_mode"]
            amended = amend_pending(params, local_context, sandbox_store, allocation_mode=allocation)
            queue = amended.get("pending_confirmations") or []
            prior = local_context.get("last_clarify") or {}
            if allocation in {"per_symbol", "total"} and prior.get("kind") == "draft_allocation" and queue:
                matches = [resolver.resolve_query(row["symbol"]).get("match") for row in queue]
                if all(matches) and all(row.get("quantity") for row in queue):
                    return {**_stage_batch(matches, [row["quantity"] for row in queue], None, run_sequence, require_confirmation=True),
                            "pending_confirmations": [], "last_clarify": None}
            return amended
        if op in {"add_watchlist", "remove_watchlist", "toggle_watchlist"}:
            action = op.split("_", 1)[0]
            flags = {key: params[key] for key in ("monitor_enabled", "auto_trade_enabled") if key in params}
            if action == "remove":
                current = team_store.status()["watchlist_items"]
                symbols = [row["symbol"] for row in current]
                if symbols and set(symbols) == {row["symbol"] for row in items}:
                    return {"kind": "ACTION_CONFIRM", "action": "clear_watchlist", "thread_id": payload.get("thread_id"),
                            "clear_watchlist_symbols": symbols, "summary": "将移出全部自选。请在当前会话回复「确认清空自选」。"}
            if action == "add":
                flags["auto_trade_enabled"] = False
            return change_watchlist(team_store, action, items, sync_display_watchlist=sync_display_watchlist, **flags)
        if op == "update_strategy":
            return _strategy_receipt(team_store, items, {key: value for key, value in params.items() if key != "symbols"})
        if op == "update_config":
            if params.get("execution_mode") == "full_auto":
                return {"kind": "ACTION_CONFIRM", "action": "full_auto", "summary": "确认开启沙盒全自动交易。"}
            patch = {}
            if params.get("auto_trade_enabled") is False or params.get("execution_mode") in {"manual", "confirm"}:
                patch["execution_mode"] = "SEMI_AUTO"
            if params.get("execution_mode") == "manual":
                patch["enabled"] = False
            if "monitoring_enabled" in params:
                patch["enabled"] = params["monitoring_enabled"]
            return change_config(team_store, patch)
        if op == "run_research":
            selected = items[:params["limit"]] if "limit" in params else items
            save_strategy = (plan["speech_act"] == "ACTION" and not plan["constraints"]["only_advice"]
                             and re.search(r"建策|制[定订].{0,6}策略|更新.{0,6}策略", message))
            store = team_store if save_strategy else _DeferredTeamRun(team_store)
            return _run_research(selected, {**request, "suppress_proposals": True}, runtime, sandbox_store, store)
        if op == "discover_topic":
            research_scope = ()
            if _SCOPE_POSITIONS.search(message):
                session = runtime.get("thread_context") or {}
                if runtime["llm_invoker"] is None:
                    if runtime["settings_store"] is None:
                        raise LocalSandboxError("SANDBOX_RESEARCH_MODEL_UNAVAILABLE", "尚未配置主题研究模型。")
                    _, _, option = _resolve_model_route(runtime["settings_store"], requested_service=payload.get("service_id", ""),
                                                        requested_model=payload.get("model", ""))
                    require_sandbox_model_grant(option, session or payload)
                symbols = [row["symbol"] for row in sandbox_store.status()["positions"]]
                research_scope = [{"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol}
                                  for symbol in symbols]
            result = _consult_candidates(
                resolver, message, payload, runtime, sandbox_store, research_scope=research_scope,
                team_store=team_store, channel=request.get("channel", "desktop"),
            )
            if isinstance(result, dict) and result["kind"] == "CANDIDATE_CONFIRM":
                card = result["confirmation"]
                card["continuation"] = _chat_continuation({
                    "account_id": team_store.account_id, "message": message, "previous": [],
                    "thread_id": payload.get("thread_id"),
                    "steps": [{"action": "discover_topic", "symbols": [], "query": message,
                               "patch": {"auto_trade_enabled": False}}],
                    "topic_candidates": card["topic_candidates"],
                })
                return result
            if isinstance(result, dict):
                return result
            return {"kind": "STATUS", "summary": "、".join(item["name"] for item in result) or "没有可核验的候选标的。"}
        if op == "stage_order":
            if len(items) > 1:
                quantity = params.get("quantity")
                if params.get("weights"):
                    return _stage_weighted(items, _decimal(params["amount"]), list(map(_decimal, params["weights"])),
                                           params.get("limit_price"), sandbox_store, run_sequence)
                if quantity is None:
                    if params.get("target_fraction", 0) * len(items) > 1:
                        raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "各股票目标权重合计超过 100%，请调整每只的目标比例。")
                    if params["side"] == "buy" and "fraction" in params:
                        cash = _decimal(sandbox_store.status()["available_cash"])
                        if _decimal(params["fraction"]) * len(items) > 1:
                            raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "各股票买入预算合计超过可用资金，请调整每只的金额或比例。")
                        params = {key: value for key, value in params.items() if key != "fraction"}
                        params["amount"] = str(cash * _decimal(step["params"]["fraction"]))
                    return stage_rebalance([({**step, "params": params}, item) for item in items])
                side = params["side"].upper()
                quantities = _batch_quantities(items, quantity, sandbox_store.status(), side,
                                               plan["constraints"]["allocation_mode"] == "total")
                if not quantities:
                    raise LocalSandboxError("GROUNDING_ALLOCATION_MISSING", "分配股数超过可卖数量或不符合零股卖出规则，请按各票可卖股数指定。")
                return _stage_batch(items, quantities, params.get("limit_price"), run_sequence, side=side, require_confirmation=True)
            return _sized_order(message, items[0], params, sandbox_store, request,
                                runtime["quote_fetcher"], runtime["allow_network_quotes"])
        if op == "create_price_rule":
            return _price_rule_reply(message=message, payload=payload, thread_context=local_context, team_store=team_store,
                                     resolver=resolver, profile_root=runtime["profile_root"])
        if op == "cancel_order":
            text = "撤销全部挂单" if params.get("scope") == "all" else f"撤销委托 {params['order_id']}"
            return _cancel_order_confirmation(text, resolver, sandbox_store)
        if op == "adjust_cash":
            amount = _signed_decimal(params["amount"])
            command_key = hashlib.sha256(f"{request['command_key']}:{step['id']}".encode()).hexdigest()
            result = sandbox_store.adjust_cash({"action": "deposit" if amount > 0 else "withdraw",
                                               "amount": abs(amount), "command_key": command_key})
            return {"kind": "ACTION_RECEIPT", "summary": f"模拟资金变动 ¥{result['adjustment']['delta']}。", **result}
        if op == "undo_last":
            return _undo_last_action(sandbox_store, team_store, sync_display_watchlist)
        if op == "knowledge" and "action" in params:
            execute_knowledge = local_context.get("execute_knowledge")
            if not callable(execute_knowledge):
                raise LocalSandboxError("SANDBOX_KNOWLEDGE_SESSION_REQUIRED", "请在已保存的沙盒会话中管理回答偏好。")
            result = execute_knowledge(params, message)
            if not isinstance(result, Mapping):
                raise LocalSandboxError("SANDBOX_KNOWLEDGE_ACTION_UNAVAILABLE", "当前会话无法处理该偏好操作。")
            return result
        single_request = dict(request)
        symbol = next(iter(params.get("symbols", ())), None)
        symbol = symbol or next(iter(_dispatch_mentions(resolver, message)), None)
        if symbol:
            single_request["symbol"] = symbol
        elif not re.search(r"这[只票股]|当前图|当前标的|图上", message):
            single_request.pop("symbol", None)
            single_request.pop("market_hint", None)
        if runtime["llm_invoker"] is None:
            single_runtime = {key: value for key, value in runtime.items() if key not in {"llm_invoker", "news_fetcher"}}
            result = run_sandbox_single_chat(sandbox_store=sandbox_store, team_store=team_store,
                                             payload=single_request, **single_runtime)
            return {"kind": "SINGLE", **result, "summary": result["turn"]["reply"]}
        reply = _model_reply("single_chat", "你是本地 A 股模拟沙盒的只读问答助手。只回答原始用户问题。",
                             message, payload=single_request, runtime=runtime)
        turn = {"turn_id": f"CHAT-{secrets.token_hex(5)}", "created_at": _now_iso(),
                "symbol": symbol, "user_message": message, "reply": reply["content"],
                "model": reply.get("model"), "service_id": reply.get("service_id")}
        return {"kind": "SINGLE", "status": "COMPLETED", "summary": reply["content"], "turn": turn}

    results = []
    completed = set()
    for step_index, step in enumerate(plan["steps"]):
        if not set(step["depends_on"]) <= completed:
            results.append({"kind": "STATUS", "summary": f"步骤 {step['id']} 跳过，前置步骤未完成。"})
            continue
        try:
            remaining = plan["steps"][step_index:]
            if len(remaining) > 1 and all(entry["op"] == "stage_order" for entry in remaining):
                # Bind each instruction now, but size it only when the preceding ticket is settled.
                stages = []
                for entry in remaining:
                    items = list(bindings.get(entry["id"], {}).values())
                    if len(items) != 1:
                        raise LocalSandboxError("SANDBOX_CHAT_ALLOCATION_INVALID", "组合调仓请逐票指定标的与目标。")
                    stages.append((entry, items[0]))
                reply = stage_rebalance(stages)
                results.append(reply)
                break
            reply = execute(step)
            if reply is None:
                raise LocalSandboxError("SANDBOX_DISPATCH_NOT_EXECUTABLE", "当前计划需要进一步明确。")
        except LocalSandboxError as exc:
            if not results and exc.code in {"SANDBOX_CONTEXT_TOO_SMALL", "SANDBOX_REASONING_UNVERIFIED"}:
                raise
            if exc.code == "GROUNDING_ALLOCATION_MISSING":
                results.append(_allocation_clarification(exc))
                break
            results.append({"kind": "STATUS", "summary": str(exc), "dispatch_status": exc.code, "dispatch_reject_reason": exc.code})
            if step["on_error"] == "stop":
                break
            continue
        results.append(reply)
        if reply.get("kind") in _CONFIRMATION_KINDS:
            break
        completed.add(step["id"])
    if not results:
        return _dispatch_fallback(sandbox_store, team_store, message, "SCHEMA_REJECTED")
    result = results[0] if len(results) == 1 else _merged_chat_reply(results, sandbox_store, team_store)
    if result.get("action") == "order" and (len(plan["steps"]) != 1 or not step["params"].get("quantity")
            or len(bindings[step["id"]]) != 1 or _DELEGATED_ALLOCATION.search(message) or _EQUAL_SPLIT.search(message)):
        result["requires_explicit_confirmation"] = True
    return result


def _undo_last_action(sandbox_store, team_store, sync_display_watchlist):
    from aq_next.sandbox_chat_actions import undo_sandbox_action

    receipts = team_store.status().get("action_receipts") or []
    target = next((row for row in reversed(receipts) if row.get("undoable") and not row.get("undone_at")), None)
    if not target:
        return {"kind": "STATUS", "summary": "当前没有可撤销的最近操作。",
                "sandbox": sandbox_store.status(), "multi_agent": team_store.status()}
    undone = undo_sandbox_action(team_store, target["receipt_id"], sync_display_watchlist=sync_display_watchlist)
    if undone.get("kind") == "ACTION_CONFIRM":
        return undone
    return {"kind": "STATUS", "summary": f"已撤销上一步操作：{target.get('summary') or target['receipt_id']}。",
            "sandbox": sandbox_store.status(), "multi_agent": team_store.status()}

@chat_projection()
def dispatch_sandbox_chat(
    *, sandbox_store, team_store, payload, profile_root=None, profile_lease=None, settings_store=None,
    resolver=None, sync_display_watchlist=None, allow_network_quotes=True, llm_invoker=None,
    quote_fetcher=None, news_fetcher=None, thread_context=None, manage_task=None,
    _in_sequence=False, _planned_action=None, _previous_items=(),
):
    """Route a sandbox chat command, using only server-assigned research authority."""
    on_event, cancel_event = agent_stream_hooks()
    _check_cancelled(cancel_event)
    message = normalize_chat_message(str(payload.get("message") or "").strip()[:2000])
    if invalid_share_quantity(message):
        return {"kind": "CLARIFY", "read_only": True, "summary": "请用完整的正整数注明股数或手数，未提交委托。"}
    if not message:
        raise LocalSandboxError("SANDBOX_CHAT_MESSAGE_REQUIRED", "请输入消息后再发送。")
    if _planned_action is None and re.fullmatch(r"(?:在吗|在不在|你好)[。！？!?]*", message):
        return {"kind": "STATUS", "read_only": True, "summary": "在。你可以回复「看看持仓」或「刚才那笔成交了吗」。"}
    if _planned_action is None and _RECENT_ORDER_QUERY.fullmatch(message):
        return _recent_order_reply(sandbox_store, thread_context)
    history_reply = _sandbox_history_reply(sandbox_store, message, thread_context)
    if history_reply is not None:
        return history_reply
    if _zero_model_health(message) is not None:
        from aq_next.sandbox_agent_tools import build_system_health_report

        health_rt = (
            {**thread_context, "profile_root": profile_root, "settings_store": settings_store}
            if isinstance(thread_context, Mapping) else
            {"profile_root": profile_root, "settings_store": settings_store}
        )
        if profile_root is not None and profile_lease is not None and "source_settings" not in health_rt:
            try:
                from aq_next.data.source_settings import DataSourceSettings
                health_rt["source_settings"] = DataSourceSettings(profile_root, profile_lease=profile_lease)
            except Exception:
                pass
        if "model_status" not in health_rt:
            default_m = team_store.status().get("default_chat_model") or {}
            health_rt["model_status"] = {
                "model": default_m.get("model") if isinstance(default_m, Mapping) else None,
                "remote_authorized": bool(payload.get("allow_remote")),
            }
        report = build_system_health_report(sandbox_store, team_store, health_rt)
        detailed = bool(_HEALTH_DETAIL.search(message))
        return {"kind": "STATUS", "summary": report["summary"], "system_health": report,
                "zero_model": True, "read_only": True,
                **({} if detailed else {"detail_url": "settings"})}
    _sandbox_context_budget(payload)
    payload = {**payload, "message": message}
    route_mode = str(payload.get("route_mode") or payload.get("mode") or "auto").lower()
    force_team = route_mode in {"team", "force_team"} or payload.get("force_team") is True
    resolver = resolver or AshareSymbolResolver(profile_root, allow_network=allow_network_quotes)

    order_terms = message.replace("追仓", "加仓").replace("平仓", "清仓")
    intent, patch = _intent(order_terms, force_team)
    if _planned_action is not None:
        intent, patch = _PLAN_ACTIONS[_planned_action["action"]], _planned_action.get("patch", {})
        if intent == "CONFIG" and patch.get("execution_mode") == "FULL_AUTO":
            intent = "FULL_AUTO"
    if route_mode == "single" and intent == "TEAM":
        intent = "SINGLE"
    runtime = dict(
        profile_root=profile_root, profile_lease=profile_lease, settings_store=settings_store,
        allow_network_quotes=allow_network_quotes, llm_invoker=llm_invoker, quote_fetcher=quote_fetcher,
        news_fetcher=news_fetcher, thread_context=thread_context,
    )
    def announce(route):
        if on_event is not None:
            on_event({"type": "dispatch_routed", "route": route})

    request = {key: payload[key] for key in (*_MODEL_FIELDS, *_CONTEXT_FIELDS, "allow_remote", "connection_id", "_cloud_grant_check") if key in payload}
    channel = ((thread_context or {}).get("dispatch_context") or {}).get("channel") or payload.get("channel") or "desktop"
    request["channel"] = channel
    if payload.get("thread_id"):
        request["thread_id"] = payload["thread_id"]
    if thread_context is not None and "command_key" in payload:
        request["command_key"] = payload["command_key"]
    request.update(message=message, trigger="USER_CHAT", auto_execute=False, suppress_proposals=bool(_NO_ORDER.search(message)))
    from aq_next.sandbox_intraday_alerts import manage_intraday_alerts, parse_intraday_alert_command
    from aq_next.sandbox_scheduled_tasks import _task_control_subject, parse_bare_task_control, parse_cooldown_edit, resolve_task_target

    unsafe = unsafe_reason(message)
    standalone = not _in_sequence and _planned_action is None and not payload.get("continuation")
    if standalone:
        if notice := compound_segment_notice(message):
            return {"kind": "CLARIFY", "summary": notice, "read_only": True}
        progress = re.fullmatch(r"(?:请|帮我)?(?:查询|查看|看看|查)?\s*(DISP-[A-Z0-9]+)\s*的?(?:进度|状态)[。？?！!]*", message, re.I)
        if progress:
            from aq_next.agent_task_dispatch import dispatch_progress_reply
            return dispatch_progress_reply(profile_root or team_store.profile_root, progress[1].upper(), profile_lease=profile_lease)
        if _TODAY_RUNS.fullmatch(message):
            return manage_scheduled_tasks(team_store, {"action": "runs", "today_only": True}, origin_channel=channel)
        if re.fullmatch(r"(?:看看账户|账户余额)[。？?！!]*", message):
            return _overview_reply(sandbox_store, team_store, message)
        if re.fullmatch(r"(?:今天赚了多少|今日盈亏)[。？?！!]*", message):
            return post_close_brief(sandbox_store, team_store)
        if re.fullmatch(r"看看我设了哪些自动化任务[。？?！!]*", message):
            from aq_next.sandbox_dispatch_actions import _brief_team
            tasks = _brief_team(team_store)["scheduled_tasks"]
            statuses = {"ACTIVE": "启用", "PAUSED": "暂停", "MISSED": "漏跑", "FAILED": "失败"}
            lines = [f"{task['task_id']} · {task['name']} · {task['run_time'] or '盘中间隔'} · "
                     f"{statuses.get(task['status'], task['status'])}" for task in tasks]
            return {"kind": "STATUS", "read_only": True, "tasks": tasks,
                    "summary": "定时自动化任务：\n" + "\n".join(lines) if lines else "还没有定时自动化任务。"}
    if standalone and _SUBJECTIVE.search(message) and re.search(r"买|卖|加仓|减仓|清仓", message):
        if unsafe in {"CREDENTIAL", "INJECTION"} or _NO_RESEARCH.search(message):
            return {"kind": "STATUS", "read_only": True, "summary": "未启动研究，也未创建委托。"}
        subject = re.split(_SUBJECTIVE, message)[0]
        subject = re.sub(r"^(?:请|帮我|先|查下|查一下|看看|分析|研究)+|(?:的)?走势[，,。\s]*$", "", subject)
        items = list(_dispatch_mentions(resolver, subject).values())
        if not items:
            items = list(_dispatch_mentions(resolver, _SUBJECTIVE.sub(" ", message)).values())
        if len(items) != 1:
            return {"kind": "CLARIFY", "read_only": True, "summary": "请点名一只要先研究走势的股票，暂不下单。"}
        research = {**request, "message": f"只读研究{items[0]['name']}走势，给出依据和结论", "suppress_proposals": True}
        result = _run_research(items, research, runtime, sandbox_store, team_store)
        decision = result["run"]["decision"]
        market = result["run"]["market_snapshot"]
        if decision.get("error_code") or decision.get("synth_failed") or not market["last_price"] or not market["source"]:
            return {**result, "read_only": True, "summary": result["summary"] + " 研判依据不足，未下单。"}
        return {**result, "read_only": True, "summary": result["summary"] + " 是否下单？请另行明确委托，本轮仅研究。"}
    scheduled_command = parse_scheduled_task_command(message, profile_root=profile_root) if standalone else None
    blocked_cooldown_edit = "冷静期" in message and (
        unsafe or _NEGATED_ACTION.search(message) or _UNCERTAIN_CREATE.search(message)
        or _CONDITIONAL.search(message) or _UNTRUSTED_INSTRUCTION.search(message)
        or re.search(r"""["'‘’]|(?:说|写)(?:过|道)?\s*(?:[:：]|(?:把|将)?\s*冷静期)""", message)
    )
    new_cd = parse_cooldown_edit(message) if standalone and not blocked_cooldown_edit else None
    future_rule = re.search(r"下个交易日|下一交易日|明天|明日|后天|下周", message)
    if standalone and not scheduled_command and new_cd is None and not future_rule and unsafe not in {"CREDENTIAL", "INJECTION"}:
        alert_cmd = parse_intraday_alert_command(
            message, resolver, shared_context=team_store.get_shared_context(), session_id=payload.get("thread_id"),
        )
        if alert_cmd:
            if alert_cmd["action"] == "explain" or unsafe and alert_cmd["action"] != "list":
                return {"kind": "STATUS", "read_only": True, "summary": alert_cmd.get("summary")
                        or "请单独发送明确的盘中提醒操作。"}
            return manage_intraday_alerts(team_store, alert_cmd, sandbox_store=sandbox_store,
                                          session_id=payload.get("thread_id"))
    reference_items = None
    if (_planned_action is None and not any(key in payload for key in ("continuation", "selected_symbols", "symbols"))
            and not scheduled_command and new_cd is None):
        reference_items = _research_reference_items(message, payload, thread_context, team_store, resolver)
        if reference_items == []:
            summary = ("请明确要研究的证券代码或简称。当前会话没有与指代数量一致的明确标的。"
                       if _MULTIPLE_STOCK_REFERENCE.search(message) else "请提供要研究的证券简称或代码。")
            return {"kind": "STATUS", "read_only": True, "summary": summary}
        if reference_items and (route_mode != "single" or len(reference_items) > 1):
            announce("run_research")
            return _run_research(reference_items, {**request, "suppress_proposals": True}, runtime,
                                 sandbox_store, _DeferredTeamRun(team_store))
        if reference_items:
            intent = "SINGLE"

    if manage_task is None:
        def manage_task(command):
            from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn

            def run_read_only(task):
                route = team_store.bind_cloud_context(settings_store, {}, weixin=True)
                return run_configured_sandbox_agent_turn(task["goal"], sandbox_store=sandbox_store, team_store=team_store,
                                                         payload=route, runtime={**runtime, "thread_context": route},
                                                         read_only=True, task_mode="scheduled")
            return manage_scheduled_tasks(team_store, command, run_agent=run_read_only, origin_channel=channel,
                                          sandbox_store=sandbox_store)

    if standalone and _READONLY_WATCH.fullmatch(message):
        command = parse_scheduled_task_command("明天09:30只读盯盘分析", profile_root=profile_root)
        result = manage_task({**command, "execution_tier": "research_only", "no_order": True, "ask_tier": False})
        return {**result, "no_order": True}
    task_control = parse_bare_task_control(message) if standalone and unsafe is None else None
    wizard_reply = (_wizard_answer(team_store, message, manage_task)
                    if unsafe is None and not blocked_cooldown_edit and new_cd is None
                    and not scheduled_command and not task_control else None)
    if wizard_reply is not None:
        return wizard_reply

    def run_sequence(steps, previous=(), *, replay=False, watchlist_order=False, per_symbol_results=None):
        results = []
        batch_rows = [dict(row) for row in (per_symbol_results or [])]
        for index, step in enumerate(steps):
            is_plan = isinstance(step, Mapping)
            clause = message if is_plan else step
            step_payload = {**payload, "message": clause}
            step_payload.pop("continuation", None)
            if not (replay and index == 0):
                step_payload.pop("selected_symbols", None)
                step_payload.pop("topic_candidates", None)
            try:
                reply = dispatch_sandbox_chat(
                    sandbox_store=sandbox_store, team_store=team_store, payload=step_payload, resolver=resolver,
                    sync_display_watchlist=sync_display_watchlist, manage_task=manage_task, **runtime,
                    _in_sequence=True, _planned_action=step if is_plan else None, _previous_items=previous,
                )
            except LocalSandboxError as exc:
                if not results:
                    raise
                reply = {"kind": "STATUS", "summary": str(exc)}
                results.append(reply)
                break
            results.append(reply)
            if is_plan and step.get("portfolio_order") and reply.get("order"):
                reply["requires_explicit_confirmation"] = True
            if is_plan and step.get("requires_explicit_confirmation") and reply["kind"] == "STATUS":
                symbol = step["watchlist_item"]["symbol"]
                for row in batch_rows:
                    if row["symbol"] == symbol:
                        row.update(status="SKIPPED", reason=reply["summary"])
                        break
            if is_plan and "portfolio_order" in step and reply["kind"] == "STATUS" and reply.get("sizing_status") != "AT_TARGET":
                break
            if batch_rows and reply.get("kind") == "ACTION_CONFIRM" and reply.get("action") == "order":
                current_symbol = (reply.get("order") or {}).get("symbol")
                for row in batch_rows:
                    if row.get("symbol") == current_symbol:
                        row["status"] = "AWAITING_CONFIRMATION"
                        if step.get("allocation_budget") is not None:
                            row["quantity"] = reply["order"]["quantity"]
                        if row.get("requires_explicit_confirmation"):
                            reply["requires_explicit_confirmation"] = True
                        break
                reply["per_symbol_results"] = [dict(row) for row in batch_rows]
                reply["retry_symbols"] = [row["symbol"] for row in batch_rows if row.get("status") == "REJECTED"]
            if not is_plan and reply["kind"] == "STATUS" and (_intent(clause, False)[0] == "ADD"
                    or _START_STOCK_MONITOR.fullmatch(clause.strip(" ，,。"))):
                break
            if reply["kind"] == "CANDIDATE_CONFIRM":
                pending = {"account_id": team_store.account_id, "message": reply["confirmation"]["message"],
                           "steps": steps[index:], "previous": list(previous)}
                reply["confirmation"]["continuation"] = _chat_continuation(pending)
                break
            if reply["kind"] == "ACTION_CONFIRM":
                if index + 1 < len(steps):
                    if reply.get("order") and not watchlist_order:
                        order_symbol = reply["order"]["symbol"]
                        previous = [{"symbol": order_symbol, "name": resolver.lookup_name(order_symbol) or order_symbol}]
                    resume = {**_confirmed_payload(payload), "message": clause}
                    pending = {"account_id": team_store.account_id, "message": clause,
                               "steps": steps[index + 1:], "previous": list(previous), "after_action": True}
                    if watchlist_order:
                        pending["watchlist_order"] = True
                    if batch_rows:
                        pending["per_symbol_results"] = [dict(row) for row in batch_rows]
                    resume["continuation"] = _chat_continuation(pending)
                    reply["resume"] = resume
                break
            if is_plan and step.get("allocation_budget") is not None:
                break
            previous = _reply_symbols(reply, resolver, clause) or previous
        output = _merged_chat_reply(results, sandbox_store, team_store)
        if batch_rows:
            output["per_symbol_results"] = [dict(row) for row in batch_rows]
            output["retry_symbols"] = [row["symbol"] for row in batch_rows if row.get("status") == "REJECTED"]
            output["summary"] = (str(output.get("summary") or "").rstrip("。") + " "
                                 + _batch_summary(batch_rows)).strip()
        return output

    link = _PROCEEDS_LINK.search(message)
    if link and not payload.get("continuation") and (reference_items or _in_sequence or _planned_action):
        return {"kind": "CLARIFY", "summary": "请单独明确换仓卖单和续买标的，未使用账户资金。"}
    if not _in_sequence and _planned_action is None and not reference_items:
        from aq_next.sandbox_session_dispatcher import build_dispatch_context, predict_dispatch
        from aq_next.sandbox_agent_tools import build_business_tools, parse_advisor_config

        if standalone and _RANK_REMOVE.search(message) and re.search(r"删|移出|移除|取消关注", message):
            from aq_next.sandbox_dispatch_actions import query_account

            result = query_account({"views": ["positions", "watchlist", "cash"], "set_op": "none"}, sandbox_store, team_store)
            symbols = result["account_views"]["watchlist"]
            screen = _local_tools(sandbox_store, team_store, runtime, request, remote=False)["screen_watchlist_quotes"]
            rows = screen(candidate_symbols=symbols)["items"]
            metrics = [f"{row['symbol']}：" + (f"{row['score']:.2%}" if row["score"] is not None else row["reason"] or "昨收未知")
                       for row in rows]
            return {**result, "read_only": True, "summary": result["summary"] + "\n卖一价相对昨收：" +
                    "；".join(metrics) + "。请确认比较口径并点名要移出的股票，尚未删除。"}

        direct = (standalone and unsafe is None and not (_NO_ORDER.search(message) or _ACTION_QUESTION.search(message)
                  or _UNTRUSTED_INSTRUCTION.search(message) or _CONDITIONAL.search(message) or _ADVICE_ONLY.search(message))
                  and not any(key in payload for key in ("selected_symbols", "symbols")))
        if direct and re.fullmatch(rf"(?:请|帮我)?清仓{_LOSS_RANK.pattern}的那只[。！!]?", message):
            from aq_next.sandbox_dispatch_actions import query_account

            result = query_account({"views": ["positions", "unrealized_pnl"], "set_op": "none"}, sandbox_store, team_store)
            positions = result["sandbox"]["positions"]
            losers = [row for row in positions if Decimal(row["unrealized_pnl"]) < 0]
            if not losers:
                return {**result, "summary": result["summary"] + "\n当前没有亏损持仓，请点名确认。"}
            worst = set()
            for field in ("unrealized_pnl", "unrealized_pnl_pct"):
                minimum = min(Decimal(row[field]) for row in losers)
                worst.update(row["symbol"] for row in losers if Decimal(row[field]) == minimum)
            if len(worst) != 1:
                return {**result, "summary": result["summary"] + "\n浮亏额与浮亏率排名不一致或并列，请点名确认。"}
            symbol = worst.pop()
            item = {"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol}
            reply = _sized_order(message, item, {"side": "sell", "fraction": 1}, sandbox_store, request, quote_fetcher, allow_network_quotes)
            return {**reply, "requires_explicit_confirmation": True,
                    "summary": result["summary"] + "\n浮亏额和浮亏率均最大。" + reply["summary"]}

        sale = re.fullmatch(rf"(?:请|帮我)?卖(?:掉|出)?\s*({_MONEY_AMOUNT})\s*的?\s*(.+?)[。！!]?", message)
        if direct and sale and not link:
            item = resolver.resolve_query(sale[2]).get("match")
            amount = _budget_amount(sale[1])
            if not item or not amount:
                return {"kind": "CLARIFY", "summary": "请核对卖出金额和股票简称。"}
            reply = _sized_order(message, item, {"side": "sell", "amount": amount}, sandbox_store, request, quote_fetcher, allow_network_quotes)
            return {**reply, "requires_explicit_confirmation": True}

        if standalone and link and (direct or re.search(r"买|卖|清仓", message)):
            if not direct:
                return {"kind": "CLARIFY", "summary": "请明确换仓的卖出与买入要求，未创建委托。"}
            left = re.sub(r"(?:然后|再|之后|后|[，,；;\s])+$", "", message[:link.start()])
            right = re.sub(r"^[，,\s]*(?:再)?(?:买入?|购买)?", "", message[link.end():]).strip(" 。！!")
            left = re.sub(r"^(?:请|帮我|先|把|将)+", "", left)
            sell = re.match(r"清仓|全卖|卖掉|卖出?", left)
            left = left[sell.end():].strip() if sell else left
            size = re.search(rf"({_DISPATCH_SHARE})\s*(股|手)$", left)
            source = resolver.resolve_query((left[:size.start()] if size else left).strip()).get("match")
            target = resolver.resolve_query(right).get("match")
            if not source or not target or source["symbol"] == target["symbol"]:
                return {"kind": "CLARIFY", "summary": "请核对换仓的卖出和买入股票。"}
            quantity = _share_quantity(size[1]) * (100 if size[2] == "手" else 1) if size else None
            amount_text = f"{quantity} 股" if size else "全部可卖的"
            terms = f"卖出{amount_text}{source['name']}，再用实际卖出净所得买入{target['name']}"
            if not size and not (sell and sell[0] in {"清仓", "全卖", "卖掉"} or link[0].startswith("卖完")):
                return {"kind": "CLARIFY", "summary": f"是否{terms}？也可指定卖出股数或金额。"}
            sizing = {"quantity": quantity} if size else {"fraction": 1}
            reply = _sized_order(message, source, {"side": "sell", **sizing}, sandbox_store, request, quote_fetcher, allow_network_quotes)
            if reply.get("order"):
                pending = {"account_id": team_store.account_id, "message": message, "thread_id": payload.get("thread_id"),
                           "previous": [source], "after_action": True, "proceeds_from": source["symbol"],
                           "steps": [{"action": "stage_order", "watchlist_item": target, "side": "BUY", "portfolio_order": True}]}
                reply["requires_explicit_confirmation"] = True
                reply["resume"] = {"message": message, "continuation": _chat_continuation(pending)}
                reply["summary"] += f" {terms}，成交结算后另行确认买单。"
            return reply

        source_context = thread_context or {}
        shared_listed = (source_context.get("dispatch_context") or {}).get("last_listed_items") or source_context.get("last_listed_items")
        if not shared_listed and not (payload.get("thread_id") or "dispatch_context" in source_context):
            shared_listed = team_store.get_shared_context().get("last_listed_items")
        shared_listed = shared_listed or ()
        top = re.search(rf"(?:只买表现最好的|挑|选前)\s*({_DISPATCH_SHARE})只(?:好(?=自选|持仓))?", message)
        fraction = _CASH_FRACTION.search(message)
        holdings = "持仓" in message and "自选" not in message
        if (direct and ("自选" in message or holdings)
                and (_DELEGATED_ALLOCATION.search(message) or top or fraction or _EQUAL_SPLIT.search(message)
                     or _BUY_ALL_WATCHLIST.search(message))
                and re.search(r"买|建仓|加仓", message) and not re.search(_SELL_ORDER_VERB, message)
                and not (_fixed_budget_split(message) or _WATCHLIST_BUY_FOLLOWUP.fullmatch(message)
                         or _negated_dispatch_action(message))):
            if _ALLOCATION_LIMIT.search(message):
                return {"kind": "STATUS", "summary": "自选自主分配暂不支持指定每股限价，本轮没有生成确认卡。"
                        "如需指定限价，请按股票逐笔填写股数和限价。"}
            budget = _budget_amount(message)
            if not budget and len(_budget_values(message)) > 1:
                return {"kind": "CLARIFY", "summary": "检测到不同的预算金额，请明确唯一的总预算。"}
            cash_fraction = None
            if fraction:
                raw = "".join((fraction[1] or fraction[2] or "").translate(_RATIO_SIGNS).split())
                value = Decimal(_share_quantity(raw)) if raw.isalpha() else Decimal(raw or "0")
                cash_fraction = value / (100 if fraction[2] else 10) if raw else Decimal("0.5")
                if budget or not 0 < cash_fraction <= 1 or _CASH_FRACTION.search(message, fraction.end()):
                    return {"kind": "CLARIFY", "summary": "请指定一个总预算或一个有效的可用资金比例。"}
            if not budget and not cash_fraction:
                return {"kind": "STATUS", "summary": "请告诉我这次打算用多少模拟资金，例如「用1万元帮我分配买入自选股」。"}
            if re.search(rf"{_DISPATCH_SHARE}(?:万)?\s*[股手]|排除|除开|剔除|跳过|除[^，,。]+(?:以?外|之外)", message):
                return {"kind": "STATUS", "summary": "这次同时指定了股数或排除条件。请按股票逐笔说明买入要求，本轮没有生成确认卡。"}
            equal = bool(_EQUAL_SPLIT.search(message))
            options = {}
            subject = message[:top.start()] + " " + message[top.end():] if top else message
            subject = _DELEGATED_ALLOCATION.sub(" ", _CASH_FRACTION.sub(" ", subject))
            subject = _SCOPE_POSITIONS.sub(" ", _SCOPE_WATCHLIST.sub(" ", _BUDGET_AMOUNT.sub(" ", subject)))
            subject = _EQUAL_SPLIT.sub(" ", _BUDGET_SPLIT_NOISE.sub(" ", subject.replace("购买", "买")))
            subject = re.sub(r"(?:请|帮我|我的|全部|所有|给|从|加仓|[，,。！!\s])+", " ", subject).strip()
            subject = re.sub(r"^(?:读取|看看|并|对|进行|用|都|\s)+|(?:都|一点|\s)+$", "", subject)
            if equal or subject:
                scope_items = _items_from_scope(message, sandbox_store, team_store, resolver)
                allowed = {row["symbol"] for row in scope_items}
                if _ordinal_positions(message):
                    items = _ordinal_items(message, shared_listed)
                    remainder = re.sub(rf"第\s*{_DISPATCH_SHARE}\s*只?", "", subject)
                    if not items or remainder.strip(" 和与及、"):
                        return {"kind": "CLARIFY", "summary": "请核对列表序号，不要混用证券名称和序号。"}
                else:
                    parts = re.split(r"[和与及、\s]+", subject) if subject else []
                    items = [resolver.resolve_query(part).get("match") for part in parts] if parts else scope_items
                    if not all(items) or len({item["symbol"] for item in items}) != len(items):
                        return {"kind": "CLARIFY", "summary": "请核对候选股票名称或代码。"}
                if any(row["symbol"] not in allowed for row in items):
                    return {"kind": "CLARIFY", "summary": "指定股票不在本轮范围内，请核对。"}
                if not items:
                    return {"kind": "STATUS", "summary": "当前范围为空，无法平分。"}
                if equal and not top:
                    if cash_fraction:
                        budget = (_decimal(sandbox_store.status()["available_cash"]) * cash_fraction).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
                    return _stage_weighted(items, budget, [Decimal(1) / len(items)] * len(items), None, sandbox_store, run_sequence)
                if subject:
                    options["candidates"] = {item["symbol"] for item in items}
            if top and not _share_quantity(top[1]):
                return {"kind": "CLARIFY", "summary": "请指定正数只股票。"}
            announce("team")
            if holdings:
                options["scope"] = "positions"
            if top:
                options.update(top_k=_share_quantity(top[1]), equal=equal)
            if cash_fraction:
                options["cash_fraction"] = cash_fraction
            return _watchlist_allocation(
                budget, sandbox_store, team_store, request,
                {**runtime, "resolver": resolver, "cancel_event": cancel_event}, run_sequence, **options,
            )
        if _BROAD_ACCOUNT_STATUS.fullmatch(message):
            return _overview_reply(sandbox_store, team_store, message)
        configuration = parse_advisor_config(message)
        if configuration and unsafe_reason(message) not in {"CREDENTIAL", "INJECTION"}:
            tool, params = configuration
            result = build_business_tools(sandbox_store, team_store, runtime, request, channel=channel)[tool](**params)
            data = result["data"]
            return {"kind": "STATUS", "summary": data.get("summary") or result.get("message"),
                    "advisor_config": result, "read_only": params["action"] in {"get", "list"}}
        if not payload.get("continuation") and not _UNTRUSTED_INSTRUCTION.search(message):
            task_ref = _session_working_memory(thread_context).get("active_task_ref")
            conversation_scoped = thread_context is not None or bool(payload.get("thread_id"))

            def task_choices():
                tasks = team_store.status().get("scheduled_tasks") or []
                if not tasks:
                    return {"kind": "STATUS", "summary": "当前还没有定时任务。"}
                choices = "\n".join(
                    f"{row['task_id']} · {row['name']}（{row.get('run_time') or '盘中间隔'}）" for row in tasks[:8]
                )
                return {"kind": "STATUS", "summary": f"请带上要操作的任务编号或名称重新发送。\n{choices}"}

            # Standalone cooldown update: "把冷静期改成 3 分钟" / "冷静期调到 90 秒"
            if new_cd is not None:
                cd_subject = re.sub(r"^(?:请\s*)?(?:把|将)?\s*", "", message).split("冷静期", 1)[0].strip().removesuffix("的")
                named_cd = _task_control_subject(cd_subject).get("target_name") if cd_subject else None
                target = resolve_task_target(team_store, message, prefer_recent=True, task_ref=task_ref,
                                             conversation_scoped=conversation_scoped,
                                             target_name=named_cd)
                if target is None:
                    if named_cd:
                        return {"kind": "STATUS", "summary": "未找到唯一匹配的定时任务，请核对完整名称或任务编号。"}
                    return task_choices()
                return manage_task({"action": "update", "task_id": target["task_id"], "cooldown_seconds": new_cd})

            compound = (parse_compound_research_and_schedule(message, resolver, profile_root=profile_root)
                        if unsafe_reason(message) is None else None)
            if compound:
                scheduled = manage_task(compound["command"])
                announce("agent_task")
                research = _agent_research(
                    compound["research"], sandbox_store, team_store,
                    {**runtime, "on_event": on_event, "cancel_event": cancel_event},
                    {**request, "message": compound["research"]}, resolver, manage_task,
                    allow_drafts=False, advisor_items=compound["items"],
                )
                return {**research, "scheduled_task": scheduled["task"],
                        "task_card": scheduled.get("task_card"),
                        "summary": scheduled["summary"] + "\n\n" + research["summary"]}
            command = scheduled_command
            if command and command.get("action") != "list" and unsafe_reason(message) is not None:
                return {"kind": "STATUS", "summary": "请单独发送明确的定时任务指令。"}
            if command:
                if command.get("action") == "create":
                    command = {**command, "ask_tier": True}
                    if _SINGLE_STOCK_REFERENCE.search(command["goal"]) and not command.get("symbols"):
                        memory = _session_working_memory(thread_context)
                        focused = memory.get("focused_symbol")
                        if not focused:
                            return {"kind": "STATUS", "summary": "请告诉我这项任务要查看哪只股票。"}
                        command["symbols"] = [focused]
                if command.get("action") == "delete":
                    command = {**command, "ask_confirmation": True}
                return manage_task(command)

            if re.fullmatch(r"(?:选\s*)?1\s*档[。！!]*", message):
                target = resolve_task_target(team_store, message, prefer_recent=True, task_ref=task_ref,
                                             conversation_scoped=conversation_scoped)
                if target and target.get("execution_tier") == "research_only":
                    return {"kind": "STATUS", "read_only": True, "summary": (
                        f"{target['task_id']} · {target['name']} 已按 1 档仅研判只读安排。"
                    )}

            control = task_control
            if control and not (control.get("strong") or control.get("has_pronoun")):
                control = None
            if control:
                target_name = control.get("target_name")
                target = resolve_task_target(team_store, message, prefer_recent=True, task_ref=task_ref,
                                             conversation_scoped=conversation_scoped,
                                             target_name=target_name)
                if target is None:
                    if target_name is not None:
                        return {"kind": "STATUS", "summary": "未找到唯一匹配的定时任务，请核对完整名称或任务编号。"}
                    return task_choices()
                if target is not None:
                    action = control["action"]
                    cmd = {"action": action, "task_id": target["task_id"]}
                    if action == "update":
                        cmd["run_time"] = control["run_time"]
                    if action == "delete":
                        cmd["ask_confirmation"] = True
                    return manage_task(cmd)

            if advisor_research_request(message):
                focused = _advisor_reference_items(message, sandbox_store, team_store, thread_context, resolver)
                if focused == []:
                    return {"kind": "STATUS", "read_only": True,
                            "summary": "当前记忆中没有数量一致的标的列表。请提供证券代码或指定持仓、自选范围。"}
                if focused is not None or channel == "weixin":
                    announce("agent_task")
                    return _agent_research(
                        message, sandbox_store, team_store,
                        {**runtime, "on_event": on_event, "cancel_event": cancel_event},
                        request, resolver, manage_task, allow_drafts=False, advisor_items=focused or [],
                    )
            if (route_mode == "auto" and _multi_source_research(message)
                    and not re.search(r"(?:买入|卖出|加仓|减仓).{0,14}\d+\s*(股|手)|加入自选|移出自选|设置规则", message)):
                announce("agent_task")
                return _agent_research(message, sandbox_store, team_store,
                                       {**runtime, "on_event": on_event, "cancel_event": cancel_event},
                                       request, resolver, manage_task)
        lookup = recognize_pingan_query(message)
        if lookup and not (_UNTRUSTED_INSTRUCTION.search(message) or _NO_RESEARCH.search(message)):
            return pingan_research_query(lookup, runtime, resolver)
        brief = _BRIEF_COMMAND.fullmatch(message)
        if brief:
            generate = pre_market_brief if brief[1] in {"盘前自检", "开盘前检查"} else post_close_brief
            return generate(sandbox_store, team_store)
        if _SIZE_QUERY.search(message):
            target_text = re.sub(r"(?:最多)?(?:可|能)?买多少(?:股)?|测算|以损定仓", " ", message)
            mentions = resolver.extract_mentions_from_text(target_text)
            match = (resolver.resolve_query(mentions["resolved"][0]["symbol"]).get("match")
                     if len(mentions["resolved"]) == 1 and not mentions["ambiguous"] else None)
            if not match:
                return {"kind": "STATUS", "read_only": True, "summary": "请指定一只股票的简称或六位代码以测算仓位。"}
            return _size_reply(sandbox_store, team_store, match["symbol"],
                               _risk_slots(message), runtime, payload)
        previous = source_context.get("previous_sandbox_result") or {}
        ordinal_amount = re.fullmatch(
            rf"(?:请|帮我|把|将)*((?:第\s*{_DISPATCH_SHARE}\s*只?\s*(?:和|与|、)?\s*)+)"
            rf"(各|每只|一共|合计|总共)?买入?\s*({_NUMBER})(万(?:元)?|元)?(自己分配|自主分配|平分)?[。！!]?", message)
        if direct and ordinal_amount and (ordinal_amount[4] or ordinal_amount[2]):
            items = _ordinal_items(ordinal_amount[1], shared_listed)
            if not items:
                return {"kind": "CLARIFY", "summary": "请核对本会话列表中的股票序号。"}
            amount = Decimal(ordinal_amount[3]) * (10000 if "万" in (ordinal_amount[4] or "") else 1)
            if len(items) == 1:
                reply = _sized_order(message, items[0], {"side": "buy", "amount": amount}, sandbox_store, request, quote_fetcher, allow_network_quotes)
                return {**reply, "requires_explicit_confirmation": True}
            if ordinal_amount[2] in {"各", "每只"}:
                if ordinal_amount[5]:
                    return {"kind": "CLARIFY", "summary": "请明确是逐票金额还是分配总预算。"}
                amount *= len(items)
            elif not ordinal_amount[5]:
                return {"kind": "CLARIFY", "summary": "请说明是各买、平分还是自主分配总预算。"}
            return _stage_weighted(items, amount, [Decimal(1) / len(items)] * len(items), None, sandbox_store, run_sequence)
        ordinal_add = re.fullmatch(
            rf"(?:请|帮我)?(?:把|将)?\s*(?:刚才(?:推荐|列出|找到)的?)?\s*第({_DISPATCH_SHARE})\s*只"
            r"(?:股票|标的)?\s*(?:加入(?:我的)?自选股?|添加到自选|加自选)[。！!]?", message,
        )
        if ordinal_add:
            candidates = shared_listed
            index = _share_quantity(ordinal_add[1]) - 1
            if 0 <= index < len(candidates):
                candidate = candidates[index]
                symbol = candidate.get("symbol")
                if symbol and re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", symbol):
                    return change_watchlist(team_store, "add", [candidate], sync_display_watchlist=sync_display_watchlist)
            return {"kind": "STATUS", "summary": "当前会话没有对应序号的已核验标的。"}
        ordinal_multi = _ORDINAL_SELECT.fullmatch(message.strip(" 。！!，,"))
        if ordinal_multi:
            picked = _ordinal_items(ordinal_multi["ordinals"], shared_listed)
            if not picked:
                return {"kind": "STATUS", "summary": "当前会话没有对应序号的已核验标的。"}
            action = "add" if ordinal_multi["verb"].startswith(("加入", "添加到", "加自选", "加到")) else "remove"
            return change_watchlist(team_store, action, picked, sync_display_watchlist=sync_display_watchlist)
        # Ordinal buy follow-up right after a recommended list (e.g. "第1只用1万买" / "第1只买100股")
        ordinal_buy = re.fullmatch(
            rf"(?:请|帮我)?(?:把|将)?\s*(?:刚才(?:推荐|列出|找到)的?)?\s*第({_DISPATCH_SHARE})\s*只(?:股票|标的)?\s*"
            rf"(?:(?:用|拿|按)\s*(?P<amt>{_NUMBER})\s*(?P<unit>万元|万块|万|元|块)\s*(?:买入|买)|"
            rf"(?:买入|买)\s*(?P<qty>\d+|[一二两三四五六七八九十百千]+)\s*(?P<qunit>股|手))"
            rf"(?:[，,\s]*限价\s*(?P<price>{_NUMBER})\s*元?)?[。！!]?",
            message,
        )
        if ordinal_buy and shared_listed:
            idx = _share_quantity(ordinal_buy[1]) - 1
            if 0 <= idx < len(shared_listed):
                sym = shared_listed[idx].get("symbol")
                if sym and re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", sym):
                    price_part = f" 限价{ordinal_buy['price']}元" if ordinal_buy["price"] else ""
                    if ordinal_buy["amt"]:
                        rewritten = f"用{ordinal_buy['amt']}{ordinal_buy['unit']}买入 {sym}{price_part}"
                    else:
                        rewritten = f"买入 {sym} {ordinal_buy['qty']}{ordinal_buy['qunit']}{price_part}"
                    return dispatch_sandbox_chat(
                        sandbox_store=sandbox_store, team_store=team_store,
                        payload={**payload, "message": rewritten}, resolver=resolver,
                        sync_display_watchlist=sync_display_watchlist, manage_task=manage_task,
                        **runtime,
                    )
        buy_reference = re.fullmatch(
            rf"(?:请|帮我)?\s*买入?\s*第({_DISPATCH_SHARE})\s*只(?:股票|标的)?[。！!\s]*", message,
        )
        if buy_reference and shared_listed:
            index = _share_quantity(buy_reference[1]) - 1
            if 0 <= index < len(shared_listed):
                item = shared_listed[index]
                return {"kind": "STATUS", "summary": (
                    f"第 {index + 1} 只是 {item.get('name') or item['symbol']}（{item['symbol']}）。"
                    "请指定模拟买入的股数和限价。"
                )}
        if message == "确认" and previous.get("action") == "scheduled_task_confirm":
            command = dict(previous.get("command") or {})
            if command.get("action") == "create" and command.get("goal"):
                command["ask_tier"] = False
                return manage_task(command)
            if command.get("action") == "delete" and command.get("task_id"):
                return manage_task(command)
            return {"kind": "STATUS", "summary": "待确认的定时任务不完整，请重新描述后再建。"}
        if message == "取消" and previous.get("action") == "scheduled_task_confirm":
            return {"kind": "STATUS", "summary": "已取消本次定时任务操作。"}
        if message == "确认清空自选":
            saved_symbols = previous.get("clear_watchlist_symbols")
            with team_store._lock:
                items = team_store.status()["watchlist_items"]
                if (payload.get("thread_id") and previous.get("thread_id") == payload["thread_id"]
                        and previous.get("action") == "clear_watchlist" and saved_symbols
                        and set(saved_symbols) == {item["symbol"] for item in items}):
                    return change_watchlist(team_store, "remove", items, sync_display_watchlist=sync_display_watchlist)
            return {"kind": "STATUS", "summary": "当前会话没有与现有自选一致的清空确认。"}
        if _CLEAR_WATCHLIST_COMMAND.fullmatch(message):
            items = team_store.status()["watchlist_items"]
            if not items:
                return {"kind": "STATUS", "summary": "自选已经是空的。"}
            return {"kind": "ACTION_CONFIRM", "action": "clear_watchlist", "thread_id": payload.get("thread_id"),
                    "clear_watchlist_symbols": [item["symbol"] for item in items],
                    "summary": "将移出当前全部自选。请在当前会话回复「确认清空自选」。"}
        if _CLEAR_WATCHLIST.search(message) and not _CLEAR_WATCHLIST_COMMAND.fullmatch(message):
            result = _state_reply(sandbox_store, team_store, message)
            result["summary"] = "清空自选会将全部标的移出自选列表。 " + result["summary"]
            return result
        if _INVENTORY_QUERY.fullmatch(message) and not re.search(r"[，,、]|以及|和|与|及", message):
            return _state_reply(sandbox_store, team_store, message)
        if (intent == "TOPIC" and _TOPIC_RECOMMENDATION.search(message)
                and not _TOPIC_WATCHLIST.search(message) and unsafe_reason(message) in {None, "QUESTION"}
                and not _ORDER.search(message)):
            return _consult_candidates(resolver, message, payload, runtime, sandbox_store,
                                       team_store=team_store, channel=channel)
        if _ORDINAL_ORDER.search(message) and not shared_listed and not (source_context.get("dispatch_context") or {}).get("pending_confirmations"):
            return {"kind": "STATUS", "summary": "请用证券简称或代码明确要下单的股票，一次只提交一只。例如“买入海特高新 100 股”。"}
        if direct and re.fullmatch(r"(?:把)?(?:全部|所有)?持仓(?:各)?(?:减仓|卖出?|卖掉)一半[。！!]?", message):
            snapshot = sandbox_store.status()
            positions = snapshot["positions"]
            skipped = [row["symbol"] for row in positions if row["available_quantity"] // 2 <
                       quantity_rule_for(row["symbol"], snapshot["sandbox_day"], sandbox=True).sell_minimum]
            steps = [{"action": "stage_order", "portfolio_order": True, "side": "SELL", "fraction": "0.5",
                      "watchlist_item": {"symbol": row["symbol"], "name": resolver.lookup_name(row["symbol"]) or row["symbol"]}}
                     for row in positions if row["symbol"] not in skipped]
            reply = run_sequence(steps) if steps else {"kind": "STATUS", "summary": "可卖持仓减半后不足一手。"}
            if skipped:
                reply["summary"] += " T+1 或减半后不足最低申报数量，跳过：" + "、".join(skipped)
            return reply
        if not _explicit_sandbox_command(message, payload, intent, patch, resolver, team_store.account_id, force_team):
            local_context = dict(source_context)
            projected = source_context.get("dispatch_context")
            if isinstance(projected, Mapping):
                local_context.update(projected)
            pending = local_context.get("pending_confirmations")
            context = build_dispatch_context(local_context, payload, pending_confirmations=pending)
            if payload.get("selected_symbols") is not None:
                raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "请先在当前会话打开对应的待确认卡片。")
            outcome = predict_dispatch(message, context, payload=request, runtime={**runtime, "cancel_event": cancel_event})
            _check_cancelled(cancel_event)
            if outcome.status == "OK":
                announce(next((step["op"] for step in outcome.plan["steps"] if step["op"] == "agent_task"), "calm"))
            if outcome.status != "OK":
                if _account_fact_request(message):
                    return _dispatch_fallback(sandbox_store, team_store, message, outcome.status, outcome.detail)
                if outcome.detail == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED":
                    raise LocalSandboxError(outcome.detail, _MODEL_DIAGNOSIS[outcome.detail])
                if outcome.status in {"INVALID_JSON", "SCHEMA_REJECTED"} and (
                    route_mode == "single" or outcome.status == "SCHEMA_REJECTED" and intent in {"SINGLE", "TEAM"}
                ) and not _UNTRUSTED_INSTRUCTION.search(message):
                    from aq_next.sandbox_session_dispatcher import _redact_account_disclosures
                    single_runtime = {key: value for key, value in runtime.items() if key not in {"llm_invoker", "news_fetcher"}}
                    single_payload = (
                        request if route_mode == "single"
                        else {**request, "message": _redact_account_disclosures(message), "include_context": False}
                    )
                    try:
                        result = run_sandbox_single_chat(
                            sandbox_store=sandbox_store, team_store=team_store,
                            payload=single_payload,
                            **single_runtime,
                        )
                    except LocalSandboxError as exc:
                        return {"kind": "STATUS", "summary": str(exc), "dispatch_status": outcome.status,
                                "dispatch_reject_reason": outcome.detail or outcome.status}
                    return {"kind": "SINGLE", **result, "summary": result["turn"]["reply"],
                            "dispatch_status": outcome.status, "dispatch_reject_reason": outcome.detail or outcome.status}
                return _dispatch_fallback(sandbox_store, team_store, message, outcome.status, outcome.detail)
            if _account_fact_request(message) and re.search(r"详细|详情|体检|总览|概览", message):
                return _state_reply(sandbox_store, team_store, message, detailed=True)
            return _run_dispatch_plan(
                outcome.plan, message, context, local_context, sandbox_store=sandbox_store, team_store=team_store,
                request=request, runtime=runtime, payload=payload, resolver=resolver,
                sync_display_watchlist=sync_display_watchlist, run_sequence=run_sequence, manage_task=manage_task,
            )

    if _planned_action is None:
        price_rule_result = _price_rule_reply(
            message=message, payload=payload, thread_context=thread_context,
            team_store=team_store, resolver=resolver, profile_root=profile_root,
        )
        if price_rule_result is not None:
            return price_rule_result
    budget_split = None
    if _planned_action is None and _fixed_budget_split(message) and re.search(r"买|建仓|下单|配置仓位", message):
        budget_split = _budget_split_terms(message)
        if budget_split is None:
            return {"kind": "STATUS", "summary": "请提供总预算及有效正比例，百分比必须合计100%。当前没有创建委托。"}
        declared = re.search(rf"买入?\s*({_DISPATCH_SHARE})只股票[。！!]?$", message)
        if declared:
            if _share_quantity(declared[1]) != len(budget_split["percentages"]):
                return {"kind": "CLARIFY", "summary": "比例个数与股票只数不符，请补齐比例和股票名称。"}
            return {"kind": "CLARIFY", "summary": "请按比例顺序提供具体股票名称或代码。"}
        if (re.search(r"买|建仓|下单", message) and not re.search(_SELL_ORDER_VERB, message)
                and not (_CONDITIONAL.search(message) or _UNTRUSTED_INSTRUCTION.search(message))
                and unsafe_reason(message) is None):
            intent = "ORDER"

    conditional = bool(_CONDITIONAL.search(message))
    followup = _WATCHLIST_BUY_FOLLOWUP.fullmatch(message)
    group_sell = _GROUP_SELL.fullmatch(message)
    clear_all = intent == "REMOVE" and patch.get("clear_all") and _planned_action is None
    clear_question = clear_all and _WATCHLIST_CLEAR_QUESTION.search(message)
    if _planned_action is None and not (reference_items or followup or group_sell) and (
        clear_question or _read_only_command(message, intent, conditional=conditional)
    ):
        result = _state_reply(sandbox_store, team_store, message)
        if clear_all:
            result["summary"] = "清空自选会将全部标的移出自选列表。 " + result["summary"]
        if re.search(r"(?:巡检|轮询)间隔", message):
            ap = result["multi_agent"]["autopilot"]
            seconds = ap.get("poll_interval_seconds", ap["poll_interval_minutes"] * 60)
            interval = f"{seconds // 60} 分钟" if seconds % 60 == 0 else f"{seconds} 秒"
            result["summary"] = f"当前巡检间隔 {interval}。 " + result["summary"]
        return result

    if conditional:
        # Keep scenario analysis in single chat even when the UI requested a team run.
        intent, patch, route_mode = "SINGLE", {}, "single"

    if not _in_sequence and not conditional:
        continuation = _read_continuation(payload, team_store.account_id)
        if continuation and (continuation.get("after_action") or payload.get("selected_symbols") is not None):
            watchlist_order = continuation.get("watchlist_order", False)
            if watchlist_order and thread_context is None:
                raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "请在原会话确认上一笔模拟委托后继续。")
            batch_rows = continuation.get("per_symbol_results") or []
            previous_result = (thread_context or {}).get("previous_sandbox_result") or {}
            if continuation.get("proceeds_from"):
                from aq_next.personal_weixin import _actual_net_proceeds

                receipt = sandbox_store.order_receipt(continuation["sale_id"]) if continuation.get("sale_id") else None
                if (not receipt or receipt["status"] != "FILLED" or receipt["order"]["side"] != "SELL"
                        or receipt["order"]["symbol"] != continuation["proceeds_from"]):
                    return {"kind": "STATUS", "summary": "尚未核实前笔卖出全部成交，未创建买单。"}
                try:
                    net = _actual_net_proceeds(receipt)
                except (InvalidOperation, KeyError, TypeError, ValueError):
                    return {"kind": "STATUS", "summary": "实际净到账金额待核对，未创建买单。"}
                target = continuation["steps"][0]["watchlist_item"]
                reply = _sized_order(message, target, {"side": "buy", "amount": net}, sandbox_store, request,
                                     quote_fetcher, allow_network_quotes)
                return {**reply, "requires_explicit_confirmation": True, "summary": f"前笔卖出实际净到账 ¥{net}。" + reply["summary"]}
            if continuation.get("batch_receipt_bound"):
                batch_rows = _refresh_batch_orders(batch_rows, sandbox_store)
            elif batch_rows and isinstance(previous_result, Mapping) and previous_result.get("kind") == "ACTION_RECEIPT":
                batch_rows = _update_batch_receipt(batch_rows, previous_result)
            return run_sequence(continuation["steps"], continuation["previous"],
                                replay=not continuation.get("after_action"), watchlist_order=watchlist_order,
                                per_symbol_results=batch_rows)
        if payload.get("selected_symbols") is None:
            if _RETRY_FAILED_BATCH.search(message):
                previous_result = (thread_context or {}).get("previous_sandbox_result") or {}
                batch_rows = previous_result.get("per_symbol_results") if isinstance(previous_result, Mapping) else None
                if not isinstance(batch_rows, list):
                    return {"kind": "STATUS", "summary": "当前会话没有可核对的多票委托结果；没有重试任何委托。"}
                if any(row.get("requires_explicit_confirmation") for row in batch_rows):
                    return {"kind": "STATUS", "summary": "请重新发送自选分配请求，我会按当前持仓和资金重新计算。"}
                retry_symbols = {row.get("symbol") for row in batch_rows if row.get("status") == "REJECTED"}
                if not retry_symbols:
                    return {"kind": "STATUS", "summary": "当前批次没有已确认失败的委托；没有重试任何委托。",
                            "per_symbol_results": batch_rows, "retry_symbols": []}
                retry_rows = [dict(row) for row in batch_rows]
                retry_steps = []
                for row in retry_rows:
                    if row.get("symbol") not in retry_symbols:
                        continue
                    row["status"] = "RETRY_PENDING"
                    item = {"symbol": row["symbol"], "name": row.get("name") or row["symbol"],
                            "board": row["symbol"][-2:]}
                    retry_steps.append({"action": "stage_order", "symbols": [], "watchlist_item": item,
                                        "side": row.get("side", "BUY"), "quantity": int(row["quantity"]),
                                        "limit_price": row.get("limit_price")})
                return run_sequence(retry_steps, watchlist_order=True, per_symbol_results=retry_rows)
            if followup and (followup["scope"] or followup["count"] or followup["each"]):
                previous = (thread_context or {}).get("previous_sandbox_result") or {}
                if followup["scope"]:
                    items = _items_from_scope(followup["scope"], sandbox_store, team_store, resolver)
                else:
                    items = previous.get("watchlist_reference") if previous.get("kind") == "STATUS" else None
                if not items:
                    return {"kind": "STATUS", "summary": "当前生效的自选范围为空或没有引用；请先在当前会话查询自选列表，或明确指定自选范围。"}
                allocation = followup["each"]
                if len(items) > 1 and not allocation:
                    quantity = followup["quantity"]
                    return {"kind": "CLARIFY", "summary": f"请明确每只 {quantity} 股还是总共 {quantity} 股（合计分配）？未创建委托。"}
                count = _share_quantity(followup["count"]) if followup["count"] else None
                if count is not None and len(items) != count:
                    source = "当前自选" if followup["scope"] else "上一条自选列表"
                    return {"kind": "STATUS", "summary": f"{source}有 {len(items)} 只，与请求数量不符；未创建委托。"}
                requested = _share_quantity(followup["quantity"])
                if not 0 < requested <= 10_000_000:
                    return {"kind": "STATUS", "summary": "请提供有效的买入股数；未创建委托。"}
                if allocation in {"合计", "总共", "一共", "共"}:
                    quantities = _batch_quantities(items, requested, sandbox_store.status(), "BUY", True)
                    if not quantities:
                        return {"kind": "STATUS", "summary": f"合计 {requested} 股无法为 {len(items)} 只股票按板块规则分配整手；请调整合计股数。未创建委托。"}
                else:
                    quantities = [requested] * len(items)
                if any(quantity > 10_000_000 for quantity in quantities):
                    return {"kind": "STATUS", "summary": "分配后的单票股数超出上限；未创建委托。"}
                return _stage_batch(items, quantities, followup["price"], run_sequence)
            purchase = _NAMED_PURCHASE.fullmatch(message)
            if purchase:
                quantity = _share_quantity(purchase["quantity"])
                if not 0 < quantity <= 10_000_000:
                    return {"kind": "STATUS", "summary": "请提供有效的买入股数，例如 100 股。"}
                target = resolver.resolve_query(purchase["target"])
                if target.get("match"):
                    return _order_confirmation(f"买入 {quantity} 股", target["match"], sandbox_store, request,
                                               quote_fetcher, allow_network_quotes)
                return {"kind": "STATUS", "summary": "请提供明确的 A 股证券简称或代码后再提交买入指令。"}
        if _ORDINAL_ORDER.search(message):
            return {"kind": "STATUS", "summary": "请用证券简称或代码明确要下单的股票，一次只提交一只。例如“买入海特高新 100 股”。"}
        if group_sell:
            snapshot = sandbox_store.status()
            positions = snapshot["positions"]
            if not positions:
                return {"kind": "STATUS", "summary": "当前沙盒持仓为空，没有可卖股票。请在持仓中有可卖股数后，按证券简称或代码逐只提交卖出指令。"}
            if not any(position["available_quantity"] for position in positions):
                return {"kind": "STATUS", "summary": "当前持仓的可卖股数为 0。请核对持仓页面的可卖股数，待有可卖股数后逐只提交卖出指令。"}
            items = shared_listed or _items_from_scope("持仓", sandbox_store, team_store, resolver)
            quantity = int(group_sell[2]) * (100 if group_sell[3] == "手" else 1)
            if len(items) != _share_quantity(group_sell[1]) or not _batch_quantities(items, quantity, snapshot, "SELL", False):
                return {"kind": "CLARIFY", "summary": "请核对列表数量、T+1 可卖股数及整手要求。"}
            return _stage_batch(items, [quantity] * len(items), group_sell[4], run_sequence, side="SELL")

    if clear_all and not _CLEAR_WATCHLIST_COMMAND.fullmatch(message):
        result = _state_reply(sandbox_store, team_store, message)
        result["summary"] = "清空自选会将全部标的移出自选列表。 " + result["summary"]
        return result
    if intent == "CANCEL_ORDER":
        return _cancel_order_confirmation(message, resolver, sandbox_store)

    if intent == "UNDO":
        return _undo_last_action(sandbox_store, team_store, sync_display_watchlist)
    if intent == "FULL_AUTO":
        return {"kind": "ACTION_CONFIRM", "action": "full_auto", "summary": "确认开启沙盒全自动交易。"}
    if intent == "CONFIG":
        result = change_config(team_store, patch)
        if patch.get("execution_mode") == "SEMI_AUTO" and result.get("undoable"):
            result["summary"] += " 重新开启全自动交易需要确认。"
        return result
    if intent == "STATUS":
        return _state_reply(sandbox_store, team_store, (_planned_action or {}).get("query") or message)
    if _planned_action is None and intent == "TEAM" and "symbols" in payload:
        symbols = payload["symbols"]
        if not isinstance(symbols, list) or not 1 <= len(symbols) <= 20:
            raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "联席请求须指定 1 至 20 只 A 股。")
        resolved = {}
        for symbol in symbols:
            match = resolver.resolve_query(symbol, allow_unverified_code=True).get("match") if isinstance(symbol, str) else None
            if not match:
                raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "联席请求包含目录中不存在的标的。")
            resolved[match["symbol"]] = match
        return _run_research(list(resolved.values()), request, runtime, sandbox_store, team_store)

    if intent == "TOPIC":
        result = _consult_candidates(resolver, (_planned_action or {}).get("query") or message, payload, runtime,
                                     sandbox_store, team_store=team_store, channel=channel)
        if isinstance(result, dict):
            return result
        items = result
        intent = "ADD"
    else:
        if intent == "ORDER":
            message = order_terms
        research = _planned_action is None and (intent == "TEAM" or (intent == "SINGLE" and _RESEARCH.search(message)))
        subject_text = _research_subject_text(message) if research else message
        if budget_split is not None:
            for pattern in (_BUDGET_AMOUNT, _BUDGET_PERCENTAGES, _BUDGET_RATIO, _BUDGET_COLLOQUIAL):
                subject_text = pattern.sub(" ", subject_text)
            subject_text = _BUDGET_SPLIT_NOISE.sub(" ", subject_text)
        implicit_order = intent == "ORDER" and _planned_action is None and _implicit_order_target(message)
        if reference_items:
            mentions = {"resolved": reference_items, "ambiguous": [], "unresolved": []}
        elif implicit_order:
            mentions = {"resolved": [], "ambiguous": [], "unresolved": []}
        elif _planned_action is not None:
            mentions = _planned_items(_planned_action, resolver, sandbox_store, team_store, request, _previous_items)
        else:
            if intent == "ORDER":
                subject_text = re.sub(r"(?<=[\u4e00-\u9fff])(?=\d+\s*(?:股|手))", " ", subject_text)
                subject_text = re.sub(
                    r"(?:的)?(?:持仓|持股|仓位)\s*(?:再)?(?:追加|加仓|补仓|增持|减仓|减持|调仓)\s*(?:到|至)?|(?:再)?(?:追加|加仓|补仓|增持|减仓|减持|调仓)\s*(?:到|至)?",
                    " ", subject_text,
                )
            mentions = resolver.extract_mentions_from_text(subject_text)
        resolved = {item["symbol"]: item for item in mentions["resolved"]}
        target = None
        if _planned_action is None and not any(mentions.values()) and not implicit_order:
            target = _target_from_action(resolver, subject_text, intent)
            if target and target.get("match"):
                item = target["match"]
                resolved[item["symbol"]] = item
            elif target and target["status"] == "AMBIGUOUS":
                mentions["ambiguous"].append(target)
            elif target and intent in {"ORDER", "REMOVE"} and not re.search(r"这[只票股]|当前|全部|所有|自选|持仓", target["query"]):
                mentions["unresolved"].append(target)
        if mentions["ambiguous"]:
            result = _ambiguity_result(mentions, payload, resolved)
            if result is not None:
                return result
        elif payload.get("selected_symbols") is not None:
            raise LocalSandboxError("SANDBOX_CHAT_SELECTION_INVALID", "未找到对应的待确认候选。")
        if mentions["unresolved"]:
            queries = "、".join(row["query"] for row in mentions["unresolved"])
            return {"kind": "STATUS", "summary": f"未在 A 股目录识别：{queries}。请补充证券简称或代码。"}
        items = list(resolved.values())
        if _planned_action is None and not items and intent in {"SINGLE", "TEAM"}:
            exact = resolver.resolve_query(subject_text)
            if exact.get("match"):
                items = [exact["match"]]
        # Implicit scope fallback: "全部自选" / "所有持仓" / "自选里的股票"
        scoped = _planned_action is None and (
            patch.get("clear_all")
            or (intent in {"TEAM", "TOGGLE", "STRATEGY"} and (_SCOPE_WATCHLIST.search(message) or _SCOPE_POSITIONS.search(message)))
            or (intent in {"TOGGLE", "STRATEGY"} and _SCOPE_ALL.search(message))
        )
        if scoped and not items:
            items = _items_from_scope(message, sandbox_store, team_store, resolver)
        if _planned_action is None and intent == "SINGLE" and items and route_mode != "single" and not _NO_RESEARCH.search(message):
            intent = "TEAM"
        explicit_chart = research and (_CHART_REFERENCE.search(message) or re.search(r"当前(?:这|的)?(?:只|票|标的)", message))
        previous_reference = research and _PREVIOUS_RESEARCH.search(message)
        chart_reference = explicit_chart or re.search(r"(?:当前(?:这|的)?(?:只|票|标的)|这[只票股]|它)(?=$|[\s，,。；;！!？?]|的|股票|标的|帮我|分析|研判|建策|买|卖|止损|止盈|设|改|关|停|加(?:入|进)?自选|加入|添加|关注|移出|移除|取消关注)", message)
        bare_team = force_team and bool(re.fullmatch(r"(?:请|帮我)?(?:召集)?(?:五角色|团队)?(?:联席|分析|研判|研究|建策)[。！!]?", message))
        generic_target = target is None or target["query"] in {"策略", "策略卡", "个股", "自动交易", "自动盯盘", "盯盘", "它们", "这些股票"}
        inherited_subject = chart_reference or implicit_order or (intent in {"TEAM", "STRATEGY", "TOGGLE"} and generic_target)
        if previous_reference and not items and not scoped:
            items = list(_previous_items) or _recent_research_items(team_store, resolver)
        if _planned_action is None and not items and not scoped and not explicit_chart and _previous_items and inherited_subject:
            items = list(_previous_items)
        if _planned_action is None and not items and not scoped and not previous_reference and (intent == "SINGLE" or chart_reference or bare_team or implicit_order):
            chart = request.get("symbol")
            if chart is None and isinstance(request.get("market_hint"), Mapping):
                chart = request["market_hint"].get("symbol")
            match = resolver.resolve_query(chart, allow_unverified_code=True).get("match") if chart else None
            if match:
                items = [match]
        if research and chart_reference and not explicit_chart and not items and not scoped and not previous_reference:
            previous = _recent_research_items(team_store, resolver)
            if len(previous) == 1:
                items = previous

    if budget_split is not None and _planned_action is None:
        if intent != "ORDER" or not re.search(r"买入|买|建仓|下单", message):
            return {"kind": "STATUS", "summary": "组合预算分票只支持明确买入；没有创建规则或委托。"}
        return _stage_weighted(items, budget_split["total_budget"], [value / 100 for value in budget_split["percentages"]],
                               None, sandbox_store, run_sequence)

    if (_planned_action is None and intent == "TOGGLE" and not items and "monitor_enabled" in patch
            and not _SCOPE_WATCHLIST.search(message) and not _START_STOCK_MONITOR.fullmatch(message.strip(" ，,。"))):
        return change_config(team_store, {"enabled": patch["monitor_enabled"]})
    if intent == "REMOVE" and patch.get("clear_all") and not items:
        return {"kind": "STATUS", "summary": "自选已经是空的。"}
    if intent in {"ADD", "REMOVE", "TOGGLE", "STRATEGY", "ORDER"} and not items:
        return {"kind": "STATUS", "summary": "请指定 A 股证券简称或代码（或先添加自选股）。"}
    if intent in {"ADD", "REMOVE", "TOGGLE"}:
        build_strategy = intent == "ADD" and not _NO_RESEARCH.search(message) and (payload.get("build_strategy") is True or _planned_action is None and route_mode != "single" and bool(_RESEARCH.search(message)) and not _TOPIC.search(message))
        add_flags = {k: v for k, v in patch.items() if k in {"monitor_enabled", "auto_trade_enabled"}}
        receipt = change_watchlist(team_store, intent.lower(), items, sync_display_watchlist=sync_display_watchlist, **add_flags)
        # Support compound ADD + inline strategy edits in the same sentence (e.g. "把海特高新加自选并把止损设成6%")
        if intent == "ADD":
            inline_strat = _extract_strategy_edits(message, {}) if _planned_action is None else {}
            if inline_strat:
                strat_res = _strategy_receipt(team_store, items, inline_strat)
                receipt = {
                    **receipt,
                    "summary": f"{receipt['summary']} {strat_res['summary']}",
                    "multi_agent": team_store.status(),
                }
        if build_strategy:
            try:
                result = _run_research(items, request, runtime, sandbox_store, team_store)
            except LocalSandboxError as exc:
                return {**receipt, "summary": f"{receipt['summary']} 联席未启动：{exc}"}
            return {**result, "action_receipt": receipt}
        return receipt
    if intent == "STRATEGY":
        return _strategy_receipt(team_store, items, patch)
    if intent == "ORDER":
        if len(items) != 1:
            return {"kind": "STATUS", "summary": "模拟下单确认一次请指定一只股票。"}
        if (_planned_action or {}).get("requires_explicit_confirmation"):
            item = items[0]
            state = team_store.status()
            if _planned_action.get("allocation_scope") == "positions":
                if item["symbol"] not in {row["symbol"] for row in sandbox_store.status()["positions"]}:
                    return {"kind": "STATUS", "summary": f"{item['name']}已不在持仓中，本笔跳过。"}
            elif item["symbol"] not in {row["symbol"] for row in state["watchlist_items"]}:
                return {"kind": "STATUS", "summary": f"{item['name']}已移出自选，本笔跳过。"}
            quote, _, reason = _watchlist_buy_quote(
                sandbox_store, item["symbol"], item["name"], state["execution_quote_mode"], runtime,
            )
            if reason:
                return {"kind": "STATUS", "summary": f"{item['name']}本笔跳过，{reason}。"}
            order = {key: _planned_action[key] for key in (
                "symbol", "side", "quantity", "limit_price", "reference_price", "quote_source", "allocation_budget",
            )}
            try:
                preview = sandbox_store.preview_order(order, execution_quote=quote)
            except LocalSandboxError as exc:
                return {"kind": "STATUS", "summary": f"{item['name']}本笔模拟买入检查未通过。{exc}"}
            number = _planned_action["batch_number"]
            return {"kind": "ACTION_CONFIRM", "action": "order", "order": order, "preflight": preview,
                    "symbol_name": item["name"], "requires_explicit_confirmation": True,
                    "summary": f"{item['name']}（{item['symbol']}）限价 ¥{order['limit_price']}/股，{order['quantity']} 股。"
                               f"回复「确认」提交第 {number} 笔模拟买单，或回复「取消」放弃。"}
        if _planned_action and "portfolio_order" in _planned_action:
            terms = _planned_action
            if terms.get("quantity"):
                # A saved quantity edit replaces the previous target/budget for this draft.
                terms = {key: value for key, value in terms.items()
                         if key not in {"amount", "target_amount", "fraction", "target_fraction", "target_quantity"}}
            return _sized_order(message, items[0], terms, sandbox_store, request, quote_fetcher, allow_network_quotes)
        order_message = _planned_order_message(_planned_action) if _planned_action is not None else message
        return _order_confirmation(
            order_message, items[0], sandbox_store, request, quote_fetcher, allow_network_quotes,
            allocation_budget=(_planned_action or {}).get("allocation_budget"),
            allocation_pct=(_planned_action or {}).get("allocation_pct"),
            allocation_total_budget=(_planned_action or {}).get("allocation_total_budget"),
        )
    if intent == "TEAM":
        if not force_team and not re.search(r"建策|制[定订].{0,6}策略|更新.{0,6}策略", message):
            return _run_research(items, {**request, "suppress_proposals": True}, runtime,
                                 sandbox_store, _DeferredTeamRun(team_store))
        return _run_research(items, request, runtime, sandbox_store, team_store)

    if items:
        request["symbol"] = items[0]["symbol"]
    elif request.get("symbol"):
        request.pop("symbol")
    if llm_invoker is None:
        single_runtime = {key: value for key, value in runtime.items() if key not in {"llm_invoker", "news_fetcher"}}
        result = run_sandbox_single_chat(sandbox_store=sandbox_store, team_store=team_store, payload=request, **single_runtime)
        return {"kind": "SINGLE", **result, "summary": result["turn"]["reply"]}
    reply = _model_reply(
        "single_chat", "你是本地 A 股模拟沙盒的研究助手。根据已提供的数据回答，明确数据缺口。",
            message, payload=request, runtime=runtime,
    )
    turn = {"turn_id": f"CHAT-{secrets.token_hex(5)}", "created_at": _now_iso(),
            "symbol": request.get("symbol"), "user_message": message, "reply": reply["content"],
            "model": reply.get("model"), "service_id": reply.get("service_id")}
    team_store.record_single_chat(turn)
    return {"kind": "SINGLE", "status": "COMPLETED", "turn": turn, "summary": turn["reply"],
            "sandbox": sandbox_store.status(), "multi_agent": team_store.status()}
