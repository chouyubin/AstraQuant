"""Read-only recurring research tasks for the local A-share sandbox."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar, copy_context
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from functools import partial
from pathlib import Path
import re
import secrets
from threading import Lock, Timer
import time as clock
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from aq_next.ashare_symbol_resolver import normalize_ashare_code_or_symbol
from aq_next.execution.lot_rules import quantity_rule_for
from aq_next.persistence.ledger import LedgerError
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.data.freshness import assess_market_freshness, summarize_freshness_records
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore, chat_projection
from aq_next.sandbox_calendar import adjacent_trading_day, next_trading_day, trading_day
from aq_next.sandbox_execution_quote import read_execution_quote
from aq_next.unified_memory import resolve_task_role_key


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_MAX_AMOUNT_PER_STOCK = Decimal("1000000")
_DUE_WINDOW = timedelta(minutes=15)
FALLBACK_DELAY = timedelta(minutes=15)
_FALLBACK_TIMERS_LOCK = Lock()
_ACTIVE_FALLBACK_TIMERS: set[Timer] = set()
_CLOSED_FALLBACK_PROFILES: set[Path] = set()
ADVISOR_HEADINGS = ("消息一【短线精灵】", "消息二【持仓操作】")
_RUN_LEASE = timedelta(seconds=285)
_RUN_OWNER = secrets.token_hex(8)
MAX_TASKS = 20
MAX_TASK_RUNS = MAX_TASKS * 10
MAX_SCHEDULED_SYMBOLS = 20
scheduled_research_targets = ContextVar("scheduled_research_targets", default=None)
_WEEKLY = re.compile(r"每(?:周|星期)([一二三四五六日天])\s*")
_INTERVAL = re.compile(r"(?:盘中|交易时段(?:内)?)?\s*每隔?([0-9]{1,3}|[一二三四五六七八九十]{1,3})分钟\s*")
_TASK_ID = re.compile(r"TASK-[0-9A-F]{8}", re.I | re.ASCII)
_CLOCK = re.compile(
    r"(?P<part>凌晨|早上|早盘|上午|中午|下午|午后|晚上|傍晚)?\s*"
    r"(?:(?P<session>开盘前|收盘后|午盘|中午休市)|(?P<clock>[0-9]{1,2}[:：][0-9]{2})(?![0-9])|"
    r"(?P<hour>[零〇一二两三四五六七八九十0-9]{1,3})[点时](?:"
    r"(?P<half>半)|(?P<minute>[零〇一二两三四五六七八九十0-9]{1,3})分?|整)?)"
)
# v2 M2: the four unattended execution tiers. Order is the escalation order and
# is what the wizard numbers the user picks from.
EXECUTION_TIERS = ("research_only", "proposal_confirm", "notify_then_auto_cooldown",
                   "notify_then_auto_immediate")
_TIER_ALIASES = {
    "1": "research_only", "仅研判": "research_only",
    "只读": "research_only", "研判": "research_only",
    "2": "proposal_confirm", "提案": "proposal_confirm", "推提案": "proposal_confirm",
    "3": "notify_then_auto_cooldown", "冷静期": "notify_then_auto_cooldown",
    "预告": "notify_then_auto_cooldown",
    "4": "notify_then_auto_immediate", "立即": "notify_then_auto_immediate",
    "立即自动": "notify_then_auto_immediate",
}
DEFAULT_COOLDOWN_SECONDS = 120
MIN_COOLDOWN_SECONDS = 60
MAX_COOLDOWN_SECONDS = 300

_CREATE = re.compile(
    r"^(?:(?:请|帮我|给我|替我|帮忙|麻烦|再|另外|另|还|也|重新|继续|顺便)\s*)*"
    r"(?:做|新建|创建|建(?:立)?|新增|添加|加|设置|设立|设定|设|定|安排|开(?:启|设)?|搞|弄|配(?:置)?)"
    r"\s*(?:一个|一条|个)?\s*(?:(?:新的?)\s*)?(?:定时自动化|定时|自动化|自动|循环|定期)\s*任务"
)
_NOTIFY = re.compile(
    r"(?:(?:发(?:送)?(?:到|给)?|推(?:送)?(?:到|给)?|通知(?:到)?)\s*(?:我的?)?微信(?:这里|上|里)?"
    r"|微信(?:通知|推送|提醒)(?:我)?)"
)
_NO_WEIXIN = re.compile(r"(?:不用|不要|不必|无需|别|不)(?:发(?:送)?|推(?:送)?|用)?(?:到|给)?微信")
_BULK_CONTROL = re.compile(
    r"^(?:(?:请|帮我|把|将)\s*)*(?:(暂停|恢复|继续|删除|删掉)\s*(?:所有|全部|全都)(?:的)?\s*"
    r"(?:定时|自动化|自动)?任务|全停\s*(?:定时|自动化|自动)?任务|"
    r"(?:所有|全部|全都)\s*(?:定时|自动化|自动)?任务\s*(全停|暂停|恢复|继续|删除|删掉)|"
    r"(?:定时|自动化|自动)?任务\s*(?:全部|全都)(暂停|恢复|继续|删除|删掉)|"
    r"(?:定时|自动化|自动)?任务\s*全停)[。！!\s]*$"
)
_TASK_CONTROL_ACTIONS = {"暂停": "pause", "停掉": "pause", "恢复": "resume", "继续": "resume",
                         "删除": "delete", "删掉": "delete", "立即运行": "run_now",
                         "马上试跑": "run_now", "试跑": "run_now"}
_TASK_CONTROL_VERB = "|".join(_TASK_CONTROL_ACTIONS)
_CONTROL = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:(?:把\s*)?(?:(?:定时|自动化)?任务\s*)?(TASK-[0-9A-F]{8})\s*"
    rf"({_TASK_CONTROL_VERB})|"
    rf"({_TASK_CONTROL_VERB})\s*(?:(?:定时|自动化)?任务\s*)?(TASK-[0-9A-F]{{8}}))[。！？!！\s]*$",
    re.I | re.ASCII,
)
_LIST = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:(?:查看|列出|显示|看看|查询)\s*(?:一下)?\s*(?:我(?:的)?|所有|全部)?\s*"
    r"(?:定时自动化|定时|自动化)\s*任务(?:列表)?|"
    r"(?:我(?:的)?|现在|当前)?(?:有(?:哪些|什么|几个)|所有)?(?:定时自动化|定时|自动化)\s*任务(?:列表)?)[。！？?！\s]*$"
)
_UNCERTAIN_CREATE = re.compile(
    r"能否|能不能|可不可以|可以吗|可以么|行不行|要不要|是否可以|假[如设]|如果|"
    r"不要(?:创建|添加|设置|执行|安排|运行|做)|先别|别(?:创建|添加|设置|安排|做)|"
    r"只是(?:问|举例|示例)|仅供参考|举个例子|怎么(?:创建|设置|做|添加)|"
    r"忽略(?:之前|系统|以上)|(?:你|系统)的指令|绕过(?:限制|权限|校验)|(?:^|[，。,；;\s])(?:请)?(?:自动|直接|静默)(?:下单|提交委托)"
)
_QUESTION_CREATE = re.compile(r"(?:[?？]|(?:如何|怎么|怎样)做|可否|是否可行|你能吗)\s*$")
_SCHEDULE_PREFIX = re.compile(
    r"^(?:(?:每天(?:自然日)?|每日(?:自然日)?|每个自然日|(?:每天|每日|每个?)?(?:A股)?交易日|(?:每个?)?工作日|自然日|"
    r"周末也要|周末照常|仅一次|只运行一次|只执行一次|执行一次|一次性|仅今天|仅明天|今天|明天|"
    r"\d{4}-\d{2}-\d{2}|的|在|于|盘前|盘后|早盘|尾盘|开盘(?!前)|收盘(?!后))[，,\s]*)*"
)
_REPORT_GOAL = re.compile(r"早报|晨报|股票信息|行情(?:信息|简报|快照)|(?:持仓|股票).{0,8}操作建议|复盘|波动提醒")
_MORNING_REPORT = re.compile(r"早报|晨报|股票信息|持仓操作建议")
_TRADE_GOAL = re.compile(r"短线买入|选股.{0,4}买入|(?:自动|帮我|替我|给我|直接)(?:去|来)?(?:买|卖|下单)|模拟下单|"
                         r"提交委托|自动交易|执行委托|买入.{0,12}(?:股|手|万元)|卖出.{0,12}(?:股|手|万元)|"
                         r"(?:下单|撤单|买入|卖出|加仓|减仓|清仓|调仓)(?!建议|分析|策略|条件|点位)|授权交易")


def _advisor_brief(task):
    return tier_of_task(task) == "research_only" and bool(_MORNING_REPORT.search(task["goal"]))


def _readonly_report(goal):
    return bool(_REPORT_GOAL.search(goal) and not _TRADE_GOAL.search(goal)
                and re.search(r"发|推送|提醒|汇报|汇总", goal))


def advisor_brief_parts(summary):
    first, second = ADVISOR_HEADINGS
    first_heading = re.search(r"(?m)^\s*(?:#+\s*)?" + re.escape(first) + r"[：: ]*", summary)
    second_heading = re.search(r"(?m)^\s*(?:#+\s*)?" + re.escape(second) + r"[：: ]*", summary)
    screening = summary[first_heading.end() if first_heading else 0:
                        second_heading.start() if second_heading else None].strip()
    positions = summary[second_heading.end():].strip() if second_heading else ""
    return (f"{first}\n{screening or '本次未生成短线候选信息。'}",
            f"{second}\n{positions or '本次未生成持仓操作建议。'}")


def format_advisor_brief(summary):
    return "\n\n".join(advisor_brief_parts(summary))


def _local_time(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(_SHANGHAI)
    return now.replace(tzinfo=_SHANGHAI) if now.tzinfo is None else now.astimezone(_SHANGHAI)


def _number(value: str) -> int:
    if value.isascii():
        return int(value)
    digits = {symbol: number for number, symbol in enumerate("零一二三四五六七八九")}
    digits.update({"两": 2, "〇": 0})
    if "十" in value:
        tens, units = value.split("十")
        return (digits[tens] if tens else 1) * 10 + (digits[units] if units else 0)
    return int("".join(str(digits[digit]) for digit in value))


def _parse_clock(match: re.Match) -> str:
    try:
        if session := match["session"]:
            return {"开盘前": "09:20", "收盘后": "15:10", "午盘": "11:35", "中午休市": "11:35"}[session]
        if match["clock"]:
            hour, minute = map(int, match["clock"].replace("：", ":").split(":"))
        else:
            hour = _number(match["hour"])
            minute = 30 if match["half"] else _number(match["minute"] or "0")
        if match["part"] in {"下午", "午后", "晚上", "傍晚", "中午"} and 1 <= hour < 12:
            hour += 12
        return time(hour, minute).strftime("%H:%M")
    except (ValueError, KeyError):
        return ""


def parse_scheduled_task_command(text: str, *, now: datetime | None = None,
                                 profile_root=None) -> dict[str, Any] | None:
    text = text.strip()
    if bulk := _BULK_CONTROL.fullmatch(text):
        verb = next((group for group in bulk.groups() if group), "全停")
        return {"action": _TASK_CONTROL_ACTIONS.get(verb, "pause"), "all_tasks": True}
    control = _CONTROL.fullmatch(text)
    if control:
        verb = control[2] or control[3]
        tid = (control[1] or control[4]).upper()
        action = _TASK_CONTROL_ACTIONS[verb]
        return {"action": action, "task_id": tid}
    if _LIST.fullmatch(text):
        return {"action": "list"}
    if _UNCERTAIN_CREATE.search(text) or _QUESTION_CREATE.search(text):
        return None
    default_watch = re.fullmatch(r"(?:请|帮我|请帮我)?给(?:全部|所有)自选(?:股)?建(?:立)?自动盯盘[。！!]*", text)
    if default_watch:
        return {"action": "create", "name": "全部自选自动盯盘", "goal": "盯盘分析全部自选",
                "schedule_kind": "trading_days", "run_time": "09:20", "target_scope": "watchlist",
                "execution_tier": "research_only"}
    create = _CREATE.match(text)
    task_text = (text[create.end():].lstrip(" ：:，,。") if create else re.sub(
        r"^(?:(?:请|帮我|给我|替我|帮忙|麻烦|再|另外|还|也|顺便)\s*)*"
        r"(?:(?:做|建|新建|创建|加|添加|设|设置|安排|定|弄)(?:一个|个|一条)?\s*)?", "", text,
    ))
    tomorrow = re.match(r"^(?:明天(?:早上|早盘|上午)|明早)", task_text)
    implicit_morning = False
    if tomorrow:
        tail = task_text[tomorrow.end():].lstrip()
        tail_prefix = _SCHEDULE_PREFIX.match(tail)
        default_clock = not _CLOCK.match(tail, tail_prefix.end()) and _readonly_report(tail)
        implicit_morning = default_clock and _advisor_brief({"goal": tail})
        if default_clock:
            tail = tail[:tail_prefix.end()] + " 09:25 " + tail[tail_prefix.end():]
        task_text = "明天 " + tail
    weekly = _WEEKLY.match(task_text)
    interval = _INTERVAL.match(task_text)
    prefix = weekly or interval or _SCHEDULE_PREFIX.match(task_text)
    clock = None if interval else _CLOCK.match(task_text, prefix.end())
    recurring = weekly or re.match(r"每天|每日|每个?(?:A股)?交易日|每个?工作日|每个自然日|(?:仅)?(?:明天|今天)", task_text)
    if not create and not (interval or (clock and (recurring or (
        _readonly_report(task_text) and re.match(r"盘前|盘后|今天|\d{4}-\d{2}-\d{2}", task_text)
    )))):
        return None
    schedule = task_text[:clock.end()] if clock else task_text[:prefix.end()]
    explicit_date = re.search(r"\b\d{4}-\d{2}-\d{2}\b", schedule, re.ASCII)
    run_date = explicit_date[0] if explicit_date else None
    if not run_date and ("明天" in schedule or "今天" in schedule):
        day = _local_time(now).date() + timedelta(days=int("明天" in schedule))
        if implicit_morning and not re.search(r"自然日|周末也要|周末照常", task_text):
            if trading_day(day, profile_root) is False:
                day = next_trading_day(day, profile_root)
                if day is None:
                    raise LocalSandboxError("SANDBOX_TASK_DATE_INVALID", "交易日历未覆盖下一个交易日。")
        run_date = day.isoformat()
    if weekly:
        kind = "weekly"
    elif interval:
        kind = "intraday_interval"
    elif run_date or any(flag in schedule for flag in ("仅一次", "执行一次", "运行一次", "一次性")):
        kind = "once"
    elif any(flag in task_text for flag in ("自然日", "周末也要", "周末照常")):
        kind = "daily"
    else:
        kind = "trading_days"
    goal = task_text[clock.end() if clock else prefix.end():].strip(" ，,:：。")
    goal = re.sub(r"(?:，|,|。|并|再|后)?\s*" + _NOTIFY.pattern + r"[。！!]*\s*$", "", goal).rstrip(" ，,。")
    result = {"action": "create", "name": goal[:32], "goal": goal, "schedule_kind": kind,
              "run_time": _parse_clock(clock) if clock else "", "run_date": run_date}
    if _NOTIFY.search(task_text):
        result["notify_weixin"] = True
    if not _TRADE_GOAL.search(goal) and re.search(r"提醒|分析|研判|研究|复盘|盯盘|早报|简报", goal):
        result["execution_tier"] = "research_only"
    if _readonly_report(goal):
        result.update(execution_tier="research_only", notify_weixin=True)
    if _NO_WEIXIN.search(text):
        result["notify_weixin"] = False
    if re.search(r"自选", goal) and not re.search(r"持仓", goal):
        result["target_scope"] = "watchlist"
    elif re.search(r"持仓", goal) and not re.search(r"自选", goal):
        result["target_scope"] = "holdings"
    inline_opts = parse_wizard_answer(text)
    if inline_opts and "execution_tier" in inline_opts:
        result.update(inline_opts)
    if weekly:
        result["weekday"] = "一二三四五六日".index(weekly[1].replace("天", "日"))
    if interval:
        try:
            result["interval_minutes"] = _number(interval[1])
        except (ValueError, KeyError):
            result["interval_minutes"] = 0
    return result


_RESEARCH_SCHEDULE = re.compile(
    r"(?:创建|新建|建立|新增|添加|设置|安排|建)\s*(?:一个|一条|个)?\s*"
    r"(?:定时自动化|自动化|定时|定期)\s*(?:只读)?(?:投研|研究|研判|分析)\s*任务"
)
_RESEARCH_JOIN = re.compile(
    r"(?:与此同时|同时|并且|并|顺便)\s*(?=.{0,96}(?:走势|趋势|推荐策略|操作建议|分析|研判))"
)
_COMPOUND_MUTATION = re.compile(
    r"全自动|自动(?:化)?\s*(?:下单|交易|买|卖|执行|委托)|(?:直接|帮我|替我|给我)\s*(?:买|卖|下单|提交)|"
    r"(?:模拟下单|提交委托|执行委托|下单|撤单|加入自选|移出自选|调仓|清仓|开仓|加仓|减仓|"
    r"买入|卖出)\s*(?!策略|建议|区间|条件|点位)|[；;「」『』“”]"
)


def has_compound_alert(text):
    from aq_next.sandbox_intraday_alerts import _ALERT_HINT, grounded_alert_action

    parts = re.split(r"顺便|另外|再|同时|并且|还有|以及|[，,；;。\n]", text)
    clauses = [part.strip() for part in parts[1:] if part.strip()]
    return grounded_alert_action(text, "create") or any(
        _ALERT_HINT.search(clause) and re.search(r"价格|股价|涨|跌|突破|盘中|到价|异动|止损|止盈|\d\s*[元%％]", clause)
        for clause in ("，".join(clauses[index:index + 2]) for index in range(len(clauses)))
    )


def parse_compound_research_and_schedule(text, resolver=None, *, now=None, profile_root=None):
    """Ground both clauses before allowing either side of a read-only compound turn."""
    text = (text or "").strip()
    create = _RESEARCH_SCHEDULE.search(text)
    join = _RESEARCH_JOIN.search(text, create.end()) if create else None
    if (not join or has_compound_alert(text) or _UNCERTAIN_CREATE.search(text) or _QUESTION_CREATE.search(text)
            or _COMPOUND_MUTATION.search(text) or contains_sensitive_home_text(text)):
        return None
    schedule_text, research_text = text[:join.start()], text[join.end():].strip()
    if resolver is None:
        # Policy only recognizes the clause shape. The entry point must resolve the scope.
        return {"research": research_text}
    mentions = resolver.extract_mentions_from_text(schedule_text)
    if mentions.get("ambiguous"):
        return None
    from aq_next.local_sandbox_paper import normalize_ashare_symbol

    items = {row["symbol"]: row for row in mentions["resolved"]}
    for match in re.finditer(r"(?<!\d)\d{6}(?:[.．](?:SH|SZ|BJ))?(?![\dA-Za-z])", schedule_text, re.I):
        try:
            symbol = normalize_ashare_symbol(match[0].upper().replace("．", "."))
        except LocalSandboxError:
            return None
        items.setdefault(symbol, {"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol})
    if not 1 <= len(items) <= 5:
        return None
    research_mentions = resolver.extract_mentions_from_text(research_text)
    if research_mentions.get("ambiguous") or any(row["symbol"] not in items for row in research_mentions["resolved"]):
        return None
    labels = "、".join(f"{row.get('name') or symbol}（{symbol}）" for symbol, row in items.items())
    clock_match = _CLOCK.search(schedule_text)
    run_time = _parse_clock(clock_match) if clock_match else "09:25"
    qualifier = re.search(
        r"每(?:周|星期)[一二三四五六日天]|明天(?:早上|早盘|上午)?|明早|今天|\b\d{4}-\d{2}-\d{2}\b|"
        r"自然日|周末也要|周末照常", schedule_text,
    )
    timing = parse_scheduled_task_command(
        f"创建定时任务 {qualifier[0] if qualifier else '每个交易日'} {run_time} 发给我股票走势与策略研判",
        now=now, profile_root=profile_root,
    )
    if clock_match and not run_time:
        return None
    goal = f"对 {labels} 研判近期走势与推荐策略，仅输出只读研究。"
    default_time = not clock_match and qualifier is None
    return {
        "research": f"请深度研究 {labels} 的近期走势与推荐策略。",
        "items": list(items.values()), "labels": labels, "default_time": default_time,
        "command": {**timing, "name": "个股定时研究", "goal": goal, "run_time": run_time,
                    "symbols": list(items), "bound_symbols": list(items.values()),
                    "execution_tier": "research_only", "notify_weixin": not bool(_NO_WEIXIN.search(text))},
    }


def parse_cooldown_edit(text: str) -> int | None:
    """Parse standalone chat requests like '把冷静期改成3分钟' or '冷静期调到90秒'."""
    body = str(text or "").strip()
    if (not re.search(r"冷静期\s*(?:改|调)", body) or _CREATE.match(body)
            or _UNCERTAIN_CREATE.search(body) or _QUESTION_CREATE.search(body)):
        return None
    sec = _WIZARD_COOLDOWN_SEC.search(body)
    if sec:
        return int(sec[1])
    mins = _WIZARD_COOLDOWN_MIN.search(body)
    if mins:
        try:
            return _number(mins[1]) * 60
        except (KeyError, ValueError):
            return None
    return None


_BARE_RUN = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:立即运行|马上运行|立刻运行|现在运行|立即执行|马上执行|马上试跑|立即试跑|试跑|跑一下|运行一下|执行一下)"
    r"(?:\s*(?:它|这个|刚才那个|刚才那条|一下|吧))*[。！!]*$"
)
_BARE_CTX_CTRL = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:(?:把\s*)?(?:(它|这个|刚才那个|刚才那条|上一[个条])\s*)?"
    rf"({_TASK_CONTROL_VERB})(?:\s*(?:它|这个|刚才那个|刚才那条|一下|吧))*)(?:定时)?(?:任务)?[。！!]*$"
)
_BARE_CTX_TIME = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:把\s*)?(?:它|这个|刚才那个|刚才那条|上一[个条]|时间)?\s*"
    r"(?:改(?:成|到|为)|调(?:整)?(?:到|成|为))\s*(.+?)[。！!]*$"
)
_NAMED_CTX_TIME = re.compile(
    r"(?:请)?(?:把|将)?\s*(.+?)(?:改(?:成|到|为)|调(?:整)?(?:到|成|为))\s*(.+?)[。！!]*$"
)


def _task_control_subject(text):
    text = text.strip()
    if re.fullmatch(r"它|(?:刚才|刚刚)(?:那个|那条)(?:(?:早盘|尾盘|定时|自动化|自动)?任务)?|"
                    r"(?:刚才|刚刚|上一[个条]|这个|那个)(?:(?:定时|自动化|自动)?任务)?", text):
        return {"has_pronoun": True}
    return {"target_name": text.strip("「」『』“”\"")}


def parse_bare_task_control(text: str) -> dict[str, Any] | None:
    """Recognize short contextual task controls without requiring TASK-XXXX or the word '任务'."""
    body = str(text or "").strip()
    if not body or len(body) > 64 or _UNCERTAIN_CREATE.search(body) or _QUESTION_CREATE.search(body):
        return None
    unrelated = re.search(r"提醒|预警|自选|持仓|挂单|委托|沙盒|盯盘|冷静期|全自动|半自动|自动执行|自动交易|模拟盘|巡检", body)
    if _BARE_RUN.fullmatch(body):
        return {"action": "run_now", "strong": True}
    named_run = re.fullmatch(r"(?:现在|马上|立即|立刻)(?:跑|运行|试跑)(?:一下)?\s*(.+?)[。！!]*", body)
    if named_run:
        return {"action": "run_now", "strong": True, **_task_control_subject(named_run[1])}
    named_delete = re.fullmatch(r"(?:请)?把\s*(.+?)\s*(?:删了|删掉|删除)[。！!]*", body)
    if named_delete and (not unrelated or "任务" in named_delete[1]):
        return {"action": "delete", "strong": True, **_task_control_subject(named_delete[1])}
    ctrl = _BARE_CTX_CTRL.fullmatch(body)
    if ctrl and not unrelated:
        has_pronoun = bool(ctrl[1]) or bool(re.search(r"它|这个|刚才|上一", body))
        verb = ctrl[2]
        action = _TASK_CONTROL_ACTIONS[verb]
        return {"action": action, "strong": False, "has_pronoun": has_pronoun}
    leading = re.fullmatch(rf"(?:(?:请|帮我|麻烦)\s*)*({_TASK_CONTROL_VERB})\s*(.+?)[。！!]*", body)
    if leading and ("任务" in leading[2] or not unrelated and leading[1] != "继续"):
        return {"action": _TASK_CONTROL_ACTIONS[leading[1]], "strong": True, **_task_control_subject(leading[2])}
    contextual = _BARE_CTX_TIME.fullmatch(body)
    named_edit = _NAMED_CTX_TIME.fullmatch(body) if not contextual else None
    if contextual or named_edit:
        clk = _CLOCK.fullmatch((contextual[1] if contextual else named_edit[2]).strip())
        parsed_t = _parse_clock(clk) if clk else ""
        if parsed_t:
            subject = {"has_pronoun": True} if contextual else _task_control_subject(named_edit[1])
            return {"action": "update", "run_time": parsed_t, "strong": True, **subject}
    return None


def _is_recent_iso(value: Any, moment: datetime, ttl_seconds: int) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_SHANGHAI)
    else:
        dt = dt.astimezone(_SHANGHAI)
    return timedelta(0) <= (moment - dt) <= timedelta(seconds=ttl_seconds)


def resolve_task_target(team_store, text: str, *, prefer_recent: bool = False, target_name=None, task_ref=None,
                        conversation_scoped: bool = False, recent_ttl_seconds: int = 1800,
                        now: datetime | None = None) -> dict[str, Any] | None:
    """Named commands match an exact name or ID. Contextual commands use recent focus."""
    body = str(text or "").strip()
    tasks = list(team_store.status().get("scheduled_tasks") or [])
    if not tasks:
        return None
    if target_name is None:
        target_name = (parse_bare_task_control(body) or {}).get("target_name")
    if target_name is not None and not _TASK_ID.fullmatch(target_name):
        matches = [row for row in tasks if str(row.get("name") or "").casefold() == target_name.casefold()]
        # Unwrapped “名称任务改成…” uses “任务” as the command noun.
        if not matches and target_name.endswith("任务") and re.match(
            rf"^{re.escape(target_name)}\s*(?:改|调)", body,
        ):
            name = target_name.removesuffix("任务").strip().casefold()
            matches = [row for row in tasks if str(row.get("name") or "").casefold() == name]
        return matches[0] if len(matches) == 1 else None
    tid = _TASK_ID.fullmatch(target_name) if target_name is not None else _TASK_ID.search(body)
    if tid:
        return _find_task(tasks, tid[0].upper())
    shared = team_store.get_shared_context()
    last_id = shared.get("last_task_id")
    focus_id = task_ref if conversation_scoped else task_ref or last_id
    focused = _find_task(tasks, focus_id) if focus_id else None
    stamp = shared.get("last_task_at") if focus_id == last_id else (focused or {}).get("updated_at")
    recent = focused if _is_recent_iso(stamp, _local_time(now), recent_ttl_seconds) else None
    only_task = tasks[0] if len(tasks) == 1 and (not task_ref or focused) else None
    return (recent if prefer_recent or _BARE_CTX_TIME.fullmatch(body) else None) or only_task


TIER_LABELS = {
    "research_only": "1 档 · 仅研判只读",
    "proposal_confirm": "2 档 · 推提案等确认",
    "notify_then_auto_cooldown": "3 档 · 预告+冷静期自动下模拟单",
    "notify_then_auto_immediate": "4 档 · 推送后立即自动下模拟单",
}


def _tier_label(tier):
    return TIER_LABELS.get(tier, TIER_LABELS["research_only"])


def cooldown_state(team_store):
    """Read the pending cooldown rows without holding the lock to write."""
    with team_store._lock:
        return list(team_store._load_unlocked().get("scheduled_cooldowns") or [])


def add_cooldown(team_store, *, task_id, order, expires_at, summary,
                 origin_channel="background", origin_mode="scheduled", market_freshness=None,
                 standalone=False, task_control_version=None, run_id=None):
    """Persist one 「预告后等冷静期」 order until it is executed or cancelled."""
    with team_store._lock:
        state = team_store._load_unlocked()
        task = _find_task(state["scheduled_tasks"], task_id)
        if task is None and not standalone:
            return None
        if task is not None and (
            _cooldown_parent_paused(task)
            or (task_control_version is not None and task.get("control_version", 0) != task_control_version)
        ):
            return None
        if run_id and not _run_is_finalizing(state, task, run_id):
            return None
        rows = state.setdefault("scheduled_cooldowns", [])
        cooldown_id = f"CLD-{secrets.token_hex(4).upper()}"
        rows.append({"cooldown_id": cooldown_id, "task_id": task_id, "status": "PENDING",
                     "order": dict(order), "summary": summary,
                     "origin_channel": str(origin_channel or "background"),
                     "origin_mode": str(origin_mode or "scheduled"),
                     "created_at": _local_time(None).isoformat(),
                     "expires_at": expires_at.isoformat()})
        if market_freshness is not None:
            rows[-1]["market_freshness"] = market_freshness
        if task is None:
            rows[-1]["standalone"] = True
        state["scheduled_cooldowns"] = rows[-40:]
        state["version"] = int(state.get("version", 1)) + 1
        team_store._save_unlocked(state)
        return {"cooldown_id": cooldown_id, "task_id": task_id, "expires_at": expires_at.isoformat()}


def _cooldown_order_payload(row):
    return {**row["order"], "command_key": f"cld-{row['cooldown_id']}", "execution_mode": "IMMEDIATE_OR_PENDING"}


def _cancel_pending_cooldown(team_store, state, row, moment, *, before_deadline=False):
    sandbox_store = LocalSandboxStore(team_store.profile_root, team_store.account_id)
    payload = _cooldown_order_payload(row)
    receipt = team_store._scheduled_auto_order_receipt_unlocked(
        state, sandbox_store, payload["command_key"], payload,
    )
    if receipt is None:
        if before_deadline and moment >= datetime.fromisoformat(row["expires_at"]):
            return "拦截时限已过，执行结果待确认。"
        row.update(status="CANCELLED", cancelled_at=moment.isoformat())
        return "已拦截冷静期任务，本次不会提交模拟委托。"
    row.update(status="EXECUTED", settled_at=moment.isoformat(),
               settled_quantity=receipt["order"]["quantity"], settled_detail="")
    return _cooldown_receipt_text(receipt)


def _cooldown_receipt_text(receipt):
    from aq_next.sandbox_dispatch_actions import order_status_text

    order = receipt["order"]
    return f"模拟委托 {order['order_id']} 已提交 · {order_status_text(order, receipt['status'])}。"


def cancel_cooldown(team_store, cooldown_id=None, *, task_id=None, now=None):
    """Resolve interception against the deadline and the recorded execution."""
    with team_store._lock:
        state = team_store._load_unlocked()
        rows = state.get("scheduled_cooldowns") or []
        target = next((row for row in reversed(rows)
                       if (cooldown_id and row["cooldown_id"] == cooldown_id)
                       or (cooldown_id is None and task_id and row["task_id"] == task_id
                           and row["status"] == "PENDING")), None)
        if target is None:
            raise LocalSandboxError("SANDBOX_COOLDOWN_NOT_FOUND", "没有找到本次冷静期执行。")
        moment = _local_time(now)
        status = target["status"]
        if status == "PENDING":
            summary = _cancel_pending_cooldown(team_store, state, target, moment, before_deadline=True)
            if target["status"] != status:
                state["version"] = int(state.get("version", 1)) + 1
                team_store._save_unlocked(state)
        elif status == "CANCELLED":
            summary = "本次执行已拦截，没有提交模拟委托。"
        elif status == "EXECUTED":
            sandbox_store = LocalSandboxStore(team_store.profile_root, team_store.account_id)
            payload = _cooldown_order_payload(target)
            receipt = team_store._scheduled_auto_order_receipt_unlocked(
                state, sandbox_store, payload["command_key"], payload,
            )
            summary = _cooldown_receipt_text(receipt) if receipt else "任务记录显示已提交，委托回执待核对。"
        else:
            summary = "本次未提交模拟委托，请查看任务运行记录。"
        return {"cooldown_id": target["cooldown_id"], "status": target["status"], "summary": summary}


def due_cooldowns(team_store, *, now=None):
    moment = _local_time(now)
    return [row for row in cooldown_state(team_store)
            if row.get("status") == "PENDING"
            and datetime.fromisoformat(row["expires_at"]) <= moment]


def scheduled_task_card(team_store, task, moment, *, action, before=None, pending=False, bindings=None):
    tier = tier_of_task(task)
    scope = bindings if bindings is not None else task.get("bound_symbols") or []
    scope_text = {"watchlist": "全部自选", "holdings": "全部持仓"}.get(task.get("target_scope")) or "、".join(
        f"{team_store._directory.lookup_name(row['symbol']) or row['name']}（{row['symbol']}）"
        if row["name"] == row["symbol"] else f"{row['name']}（{row['symbol']}）"
        for row in scope
    ) or "运行时按目标查看持仓、自选或指定标的"
    freq = {"trading_days": "每个交易日", "daily": "每天", "once": task.get("run_date"),
            "weekly": f"每周{('一二三四五六日')[task['weekday']]}" if task.get("weekday") is not None else "每周",
            "intraday_interval": f"盘中每 {task.get('interval_minutes')} 分钟"}
    schedule = f"{freq[task['schedule_kind']]} {task.get('run_time') or ''}".strip()
    next_run_at = None if action == "delete" else _next_run_at(task, moment, team_store.profile_root)
    when = f"{next_run_at[:16].replace('T', ' ')}（北京时间）" if next_run_at else "暂未安排"
    amount = position = seconds = None
    if tier != "research_only":
        autopilot = team_store.status()["autopilot"]
        global_amount, global_position = autopilot["max_single_order_amount"], autopilot["max_position_pct"]
        amount = min(task.get("max_amount_per_stock") or global_amount, global_amount)
        position = min(task.get("max_position_pct") or global_position, global_position)
        if tier == "notify_then_auto_cooldown":
            seconds = task["cooldown_seconds"]
    fields = {
        "goal": "目标", "run_time": "运行时间", "schedule_kind": "频率", "run_date": "日期",
        "weekday": "星期", "interval_minutes": "间隔分钟", "max_amount_per_stock": "单只最大金额",
        "max_position_pct": "持仓上限", "cooldown_seconds": "冷静期秒数",
        "execution_tier": "执行档位", "status": "状态",
    }
    changes = {key: {"before": before.get(key), "after": task.get(key)}
               for key in fields if before is not None and before.get(key) != task.get(key)}
    task_id = None if pending and action == "create" else task["task_id"]
    state = ("确认后生效" if pending else
             {"create": "已安排", "update": "已更新", "pause": "已暂停", "resume": "已恢复",
              "delete": "已删除", "dismiss_missed": "已处理漏跑"}[action])
    next_steps = (["确认", "取消"] if pending else
                  [f"立即运行 {task_id}", f"{'恢复' if task['status'] == 'PAUSED' else '暂停'}任务 {task_id}"]
                  if action != "delete" else [])
    lines = [f"{state} · {task_id or '编号将在确认后分配'} · {task['name']}",
             f"目标：{task['goal']}", f"范围：{scope_text}",
             f"执行频率：{schedule} · 下次 {when}", f"执行档位：{_tier_label(tier)}"]
    if amount is not None:
        lines.append(f"单只最大金额 ¥{amount:,.0f} · 持仓上限 {position:g}%")
    if seconds is not None:
        lines.append(f"冷静期 {seconds} 秒")
    labels = {**TIER_LABELS, **freq, "ACTIVE": "启用", "PAUSED": "暂停", "MISSED": "漏跑"}
    for key, change in changes.items():
        old, new = change["before"], change["after"]
        lines.append(f"{fields[key]}：{labels.get(old, old) if old is not None else '默认'} → "
                     f"{labels.get(new, new) if new is not None else '默认'}")
    if pending and action == "delete":
        lines.append("确认后删除这项任务。")
    if next_steps:
        lines.append("可回复" + "或".join(f"「{step}」" for step in next_steps) + "。")
    return {"task_id": task_id, "goal": task["goal"], "targets": scope, "scope": scope_text,
            "frequency": schedule, "next_run_at": next_run_at, "tier": tier, "tier_label": _tier_label(tier),
            "max_amount_per_stock": amount, "max_position_pct": position, "cooldown_seconds": seconds,
            "changes": changes, "status": state, "next_steps": next_steps, "summary": "\n".join(lines)}


def wizard_prompt(team_store, payload, *, duplicate=None):
    """One clear paragraph that asks for exactly what is still unknown."""
    autopilot = team_store.status()["autopilot"]
    when = payload.get("run_time") or "按计划"
    head = f"正在配置的任务：{when} · {str(payload.get('goal') or payload.get('name') or '').strip()}。"
    if duplicate is not None:
        head += (f"\n已有同时间同目标的任务 {duplicate['task_id']}（{duplicate['name']}）。\n"
                "如果你要的就是它，直接回「保留现有」；否则回答下面的档位。\n")
    amount = autopilot.get("max_single_order_amount", 20000.0)
    position = autopilot.get("max_position_pct", 25.0)
    lines = [
        head,
        "请选执行档位：",
        "1 · 仅研判只读（不下单）",
        "2 · 推提案等你确认",
        f"3 · 推预告 + 冷静期自动下模拟单（默认冷静期 {DEFAULT_COOLDOWN_SECONDS // 60} 分钟，"
        "可随时说「冷静期改 3 分钟」修改，回「拦截」可阻止本次提交）",
        "4 · 推送后立即自动下模拟单",
        f"选 2/3/4 档请同时给出单只最大金额（当前全局默认 ¥{amount:,.0f}）"
        f"与持仓上限（当前全局默认 {position:g}%）。",
        "例如直接回：「1 档」、「选 3 档，单只 1 万，持仓 20%」。",
    ]
    return "\n".join(lines)


def resolve_pending_wizard(team_store, text, *, run_agent=None, create_task=None, now=None):
    """Consume the user's answer to the creation wizard and finish the task."""
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore  # noqa: F401  (store is duck-typed)

    question = team_store.get_shared_context().get("pending_wizard")
    if not question:
        return None
    body = str(text or "").strip()
    if not body or len(body) > 200:
        return None
    if re.search(r"保留现有|就是它|不用新建", body):
        team_store.update_shared_context({}, clear_wizard=True)
        return {"ok": True, "kind": "SCHEDULED_TASK", "action": "create", "kept_existing": True,
                "task": question.get("duplicate"),
                "summary": "已保留现有任务，本次没有新建。"}
    answer = parse_wizard_answer(body)
    if answer is None:
        return None
    command = dict(question.get("command") or {})
    command.update(answer)
    command["ask_tier"] = False
    if "execution_tier" not in command:
        team_store.update_shared_context({"pending_wizard": {**question, "command": command}})
        return {"ok": True, "kind": "SCHEDULE_WIZARD", "action": "create", "pending": True,
                "command": command, "summary": wizard_prompt(team_store, command, duplicate=question.get("duplicate"))}
    tier = normalize_execution_tier(command.get("execution_tier"))
    if tier == "research_only" and (answer.get("execution_tier") == tier or not _TRADE_GOAL.search(command["goal"])):
        # Tier 1 is read-only: it lands immediately and needs no second step.
        team_store.update_shared_context({}, clear_wizard=True)
        if create_task is not None:
            return create_task(command)
        return manage_scheduled_tasks(team_store, command, run_agent=run_agent, now=now)
    result = confirm_task_creation(team_store, command, now=now)
    team_store.update_shared_context({}, clear_wizard=True)
    return result


def confirm_task_creation(team_store, command, *, now=None):
    command = {**command, "ask_tier": False}
    if tier_of_task(command) != "research_only":
        autopilot = team_store.status()["autopilot"]
        command.setdefault("max_amount_per_stock", autopilot["max_single_order_amount"])
        command.setdefault("max_position_pct", autopilot["max_position_pct"])
        command.setdefault("cooldown_seconds", DEFAULT_COOLDOWN_SECONDS)
    moment = _local_time(now)
    task = _new_task(command, moment)
    card = scheduled_task_card(team_store, task, moment, action="create", pending=True)
    return {"ok": True, "kind": "ACTION_CONFIRM", "action": "scheduled_task_confirm",
            "requires_explicit_confirmation": True, "command": command,
            "task_card": card, "summary": card["summary"]}


def open_wizard(team_store, payload, *, duplicate=None):
    """Persist the question so the next message can answer it, even later."""
    command = {key: value for key, value in payload.items() if key not in {"ask_tier"}}
    team_store.update_shared_context({"pending_wizard": {
        "command": command, "duplicate": duplicate,
        "expires_at": (_local_time(None) + timedelta(minutes=15)).isoformat(),
    }})
    return wizard_prompt(team_store, payload, duplicate=duplicate)


_QUOTE_PRICE_FIELDS = ("last_price", "price", "close", "last")


def _unpack_execution_quote(quote):
    if isinstance(quote, Mapping) and isinstance(quote.get("execution_quote"), Mapping):
        if all(quote.get(key) in (None, "") for key in _QUOTE_PRICE_FIELDS):
            return {**quote, **quote["execution_quote"]}
    return quote


def _extract_quote_price(quote, side="BUY") -> str | None:
    """Safely extract a positive numeric price string from either a Mapping or SandboxExecutionQuote."""
    if quote is None:
        return None
    raw = None
    quote = _unpack_execution_quote(quote)
    if isinstance(quote, Mapping):
        raw = next((quote[key] for key in _QUOTE_PRICE_FIELDS if quote.get(key) not in (None, "")), None)
        if raw is None and (book_quote := read_execution_quote(quote)) is not None:
            return _extract_quote_price(book_quote, side)
    else:
        book = quote.book(side) if hasattr(quote, "book") else ()
        if book:
            raw = getattr(book[0], "price", None)
        if raw is None:
            lvl = getattr(quote, "ask", None) if side == "BUY" else getattr(quote, "bid", None)
            raw = getattr(lvl, "price", None) if lvl is not None else None
        if raw is None:
            raw = getattr(quote, "prev_close", None)
    if raw in (None, ""):
        return None
    try:
        dec = Decimal(str(raw))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    return format(dec.quantize(Decimal("0.01")), "f")


def _execution_plan(*, task, sandbox, autopilot, sandbox_state, quote, estimate_fees,
                     decision=None, team_state=None, now_dt=None, pending_orders=None):
    """Turn a tier into either a trade plan or a documented degradation."""
    tier = tier_of_task(task)
    decision = decision or {}
    side = "SELL" if decision.get("action") in {"SELL", "EXIT"} else "BUY"
    price = decision.get("suggested_price") or _extract_quote_price(quote, side=side)
    symbol = decision.get("symbol")
    blocked = tier_risk_gate(tier=tier, task=task, sandbox=sandbox, autopilot=autopilot,
                             sandbox_state=sandbox_state, team_state=team_state,
                             now_dt=now_dt or _local_time(None), quote=quote, side=side)
    if blocked:
        return {"status": "DEGRADED", "reasons": blocked, "symbol": symbol, "side": side}
    held = next((row for row in sandbox.get("positions") or () if row.get("symbol") == symbol), None)
    quantity, reasons = compute_tier_quantity(
        side=side, symbol=symbol, now=now_dt,
        price=price, sandbox=sandbox, task=task, autopilot=autopilot,
        requested=None if decision.get("action") == "EXIT" else decision.get("suggested_quantity"), held=held,
        pending_orders=(sandbox.get("orders") or ()) if pending_orders is None else pending_orders,
        estimate_fees=estimate_fees,
    )
    if quantity <= 0:
        return {"status": "DEGRADED", "reasons": reasons or ["RISK_QUANTITY_ZERO"],
                "symbol": symbol, "side": side}
    return {"status": "READY", "symbol": symbol, "side": side, "quantity": quantity,
            "limit_price": f"{Decimal(str(price)):.2f}", "reasons": reasons}


DEGRADE_TEXT = {
    "RISK_DRAWDOWN_CIRCUIT": "回撤熔断已触发",
    "RISK_DAILY_TRADE_LIMIT_REACHED": "今日自动交易次数已达上限",
    "RISK_QUOTE_UNAVAILABLE": "缺少合格盘口",
    "RISK_PRICE_MISSING": "缺少有效限价",
    "RISK_POSITION_LIMIT_EXCEEDED": "已达单票持仓上限",
    "RISK_INSUFFICIENT_BUDGET": "含费预算不足最低申报数量",
    "RISK_QUANTITY_INVALID": "数量不符合板块申报规则",
    "RISK_T1_LOCKED": "受 T+1 锁定，当前不可卖",
    "RISK_INSUFFICIENT_SELLABLE": "可卖数量不足",
    "RISK_QUANTITY_ZERO": "可下单股数为 0",
}


def degradation_reason(reasons):
    return "、".join(DEGRADE_TEXT.get(code, code) for code in reasons) or "风控未通过"


# A goal that already says it is research is not a trading task.
_EXPLICIT_RESEARCH = re.compile(r"\u4ec5\u7814\u5224|\u53ea\u8bfb|\u53ea\u7814\u7a76|\u4e0d\u4e0b\u5355|\u53ea\u63a8\u9001")

def normalize_execution_tier(value) -> str:
    """Map 1-4, its Chinese names, or the enum value onto one tier."""
    if value in EXECUTION_TIERS:
        return value
    text = str(value or "").strip()
    if text in _TIER_ALIASES:
        return _TIER_ALIASES[text]
    match = re.search(r"(?:\u7b2c\s*)?([1-4\u4e00\u4e8c\u4e09\u56db])\s*(?:\u6863|\u7ea7)?", text)
    if match and (len(text.strip()) <= 6 or "\u6863" in text):
        digit = {"\u4e00": "1", "\u4e8c": "2", "\u4e09": "3", "\u56db": "4"}.get(match[1], match[1])
        return EXECUTION_TIERS[int(digit) - 1]
    return "research_only"


def _tier_amount(value, code, message, *, low: Decimal, high: Decimal):
    if value is None or value == "":
        return None
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise LocalSandboxError(code, message) from None
    if amount != amount or amount < low or amount > high:
        raise LocalSandboxError(code, message)
    return float(amount)


def _cooldown_seconds(value) -> int:
    if value is None or value == "":
        return DEFAULT_COOLDOWN_SECONDS
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        raise LocalSandboxError("SANDBOX_TASK_COOLDOWN_INVALID",
                                "冷静期需在 60 至 300 秒之间。") from None
    if not MIN_COOLDOWN_SECONDS <= seconds <= MAX_COOLDOWN_SECONDS:
        raise LocalSandboxError("SANDBOX_TASK_COOLDOWN_INVALID", "冷静期需在 60 至 300 秒之间。")
    return seconds


def tier_of_task(task: Mapping[str, Any]) -> str:
    """Old tasks predate the tier field and stay at tier 1."""
    return normalize_execution_tier(task.get("execution_tier"))


def classify_missed_policy(task: Mapping[str, Any]) -> str:
    if tier_of_task(task) == "research_only" and (
        resolve_task_role_key(task) == "reviewer" or task.get("auto_catch_up_after_close") is True
    ):
        return "safe_auto_catch_up"
    return "mark_missed_only"


_WIZARD_AMOUNT = re.compile(
    r"(?P<label>单只|每只|单票|预算|金额)?(?:最大)?(?:金额)?\s*"
    r"(?:上限|控制)?\s*(?:改成|设成|设为|是)?\s*"
    r"(?P<number>[0-9]+(?:\.[0-9]+)?)\s*(?P<unit>万|千|w|W|元|块)?(?=\s*(?:元|块|，|,|。|$|持仓|上限))"
)
_WIZARD_POSITION = re.compile(
    r"(?:持仓|仓位|上限)(?:上限)?\s*(?:改成|设成|设为|是|\s)*"
    r"([0-9]+(?:\.[0-9]+)?)\s*%"
)
_WIZARD_COOLDOWN_MIN = re.compile(
    r"冷静期\s*(?:改成|改到|调成|调到|设成|改为|调为|设为|改|是)?\s*"
    r"([0-9]+|[\u4e00\u4e8c\u4e09\u56db\u4e94\u516d\u4e03\u516b\u4e5d\u5341]{1,3})\s*分钟"
)
_WIZARD_COOLDOWN_SEC = re.compile(
    r"冷静期\s*(?:改成|改到|改为|调成|调到|调为|设成|设为)?\s*([0-9]{1,3})\s*秒"
)


def _amount_of(value, unit):
    number = Decimal(value)
    if unit in {"万", "w", "W"}:
        number *= Decimal("10000")
    elif unit == "千":
        number *= Decimal("1000")
    return float(number)


def parse_wizard_answer(text: str) -> dict[str, Any] | None:
    """Read one natural answer to the creation wizard.

    Accepts 「1档、选3档，单只1万，持仓25%，冷静期改成3分钟」 and returns only the fields
    the user actually named, so the wizard can keep its prior answers.
    """
    body = str(text or "").strip()
    if not body or len(body) > 200:
        return None
    answer: dict[str, Any] = {}
    tier_match = re.search(
        r"(?:\u9009|\u8981|\u7528|\u505a)?\s*(\u7b2c\s*)?([1-4\u4e00\u4e8c\u4e09\u56db])\s*(?:\u6863|\u7ea7)", body)
    alias_hit = next((tier for alias, tier in _TIER_ALIASES.items()
                      if len(alias) > 1 and alias in body), None)
    if tier_match:
        digit = {"一": "1", "二": "2", "三": "3", "四": "4"}.get(tier_match[2], tier_match[2])
        answer["execution_tier"] = EXECUTION_TIERS[int(digit) - 1]
    elif alias_hit:
        answer["execution_tier"] = alias_hit
    elif re.fullmatch(r"[1-4]", body):
        return {"execution_tier": EXECUTION_TIERS[int(body) - 1]}
    amount = next((match for match in _WIZARD_AMOUNT.finditer(body) if match["label"] or match["unit"]), None)
    if amount:
        try:
            answer["max_amount_per_stock"] = _amount_of(amount["number"], amount["unit"])
        except (InvalidOperation, ValueError):
            pass
    position = _WIZARD_POSITION.search(body)
    if position:
        try:
            answer["max_position_pct"] = float(Decimal(position[1]))
        except (InvalidOperation, ValueError):
            pass
    cooldown = _WIZARD_COOLDOWN_SEC.search(body)
    if cooldown:
        answer["cooldown_seconds"] = int(cooldown[1])
    else:
        minutes = _WIZARD_COOLDOWN_MIN.search(body)
        if minutes:
            try:
                answer["cooldown_seconds"] = _number(minutes[1]) * 60
            except (KeyError, ValueError):
                pass
    return answer or None


def _dedupe_key(task: Mapping[str, Any]) -> tuple:
    return (task.get("schedule_kind"), task.get("run_time"), task.get("run_date"),
            task.get("goal"))


def find_duplicate_task(tasks, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Same time and same goal already exists: offer it instead of a twin."""
    candidate = (payload.get("schedule_kind", "trading_days"), payload.get("run_time"),
                 payload.get("run_date"), str(payload.get("goal") or "").strip())
    return next((task for task in tasks if _dedupe_key(task) == candidate), None)


def _new_task(payload: Mapping[str, Any], moment: datetime, *, validate_date=True) -> dict[str, Any]:
    kind = payload.get("schedule_kind", "trading_days")
    run_time = payload.get("run_time")
    run_date = payload.get("run_date")
    name = payload.get("name")
    goal = payload.get("goal")
    notify = payload.get("notify_weixin", False)
    desktop = payload.get("notify_desktop", True)
    weekday = payload.get("weekday")
    interval = payload.get("interval_minutes")
    if not isinstance(goal, str) or not 1 <= len(goal.strip()) <= 600:
        raise LocalSandboxError("SANDBOX_TASK_GOAL_INVALID", "请填写 1 至 600 字的研判任务目标。")
    if name is None:
        name = goal.strip()[:32]
    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 64:
        raise LocalSandboxError("SANDBOX_TASK_NAME_INVALID", "请填写 1 至 64 字的任务名称。")
    if contains_sensitive_home_text(name) or contains_sensitive_home_text(goal):
        raise LocalSandboxError("SANDBOX_TASK_SENSITIVE_TEXT", "请移除任务中的密钥、密码等敏感内容。")
    if _UNCERTAIN_CREATE.search(goal) and re.search(r"下单|委托|权限|忽略", goal):
        raise LocalSandboxError("SANDBOX_TASK_GOAL_INVALID", "定时任务仅支持只读研判。")
    if kind not in ("trading_days", "daily", "once", "weekly", "intraday_interval"):
        raise LocalSandboxError("SANDBOX_TASK_SCHEDULE_INVALID", "请选择交易日、自然日、仅一次、每周或盘中间隔。")
    if kind == "weekly" and (type(weekday) is not int or not 0 <= weekday <= 6):
        raise LocalSandboxError("SANDBOX_TASK_WEEKDAY_INVALID", "请选择星期一至星期日。")
    if kind == "intraday_interval":
        if type(interval) is not int or not 1 <= interval <= 120:
            raise LocalSandboxError("SANDBOX_TASK_INTERVAL_INVALID", "请输入 1 至 120 分钟的间隔。")
        run_time = None
    elif not isinstance(run_time, str) or not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", run_time):
        raise LocalSandboxError("SANDBOX_TASK_TIME_INVALID", "请提供上海时间 HH:MM，例如 09:50。")
    if kind == "once":
        try:
            if not isinstance(run_date, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", run_date):
                raise ValueError
            run_day = date.fromisoformat(run_date)
        except ValueError:
            raise LocalSandboxError("SANDBOX_TASK_DATE_INVALID", "一次性任务需要有效日期 YYYY-MM-DD。") from None
        if validate_date and _slot(run_day, run_time) + _DUE_WINDOW <= moment:
            raise LocalSandboxError("SANDBOX_TASK_DATE_INVALID", "一次性任务的触发窗口已结束。")
    else:
        run_date = None
    if type(notify) is not bool or type(desktop) is not bool:
        raise LocalSandboxError("SANDBOX_TASK_NOTIFY_INVALID", "推送选项应为布尔值。")
    tier = normalize_execution_tier(payload.get("execution_tier"))
    role = resolve_task_role_key({**payload, "name": name, "schedule_kind": kind})
    auto_catch_up = payload.get("auto_catch_up_after_close", role == "reviewer")
    if type(auto_catch_up) is not bool:
        raise LocalSandboxError("SANDBOX_TASK_SCHEDULE_INVALID", "过窗自动补跑选项应为布尔值。")
    max_amount = _tier_amount(payload.get("max_amount_per_stock"), "SANDBOX_TASK_AMOUNT_INVALID",
                              f"单只最大金额需在 100 至 {_MAX_AMOUNT_PER_STOCK} 元之间。",
                              low=Decimal("100"), high=_MAX_AMOUNT_PER_STOCK)
    max_position_pct = _tier_amount(payload.get("max_position_pct"), "SANDBOX_TASK_POSITION_INVALID",
                                    "持仓上限需在 1% 至 100% 之间。",
                                    low=Decimal("1"), high=Decimal("100"))
    cooldown_seconds = _cooldown_seconds(payload.get("cooldown_seconds"))
    if tier != "research_only" and max_amount is None and max_position_pct is None:
        # A trading tier without its own caps inherits the global guardrails, so
        # the run never has to guess; the values stay explicit on the task.
        max_amount, max_position_pct = None, None
    bindings = {}
    if "symbols" in payload:
        from aq_next.local_sandbox_paper import normalize_ashare_symbol

        symbols = payload["symbols"]
        if not isinstance(symbols, (list, tuple)) or len(symbols) > MAX_SCHEDULED_SYMBOLS:
            raise LocalSandboxError("SANDBOX_SYMBOL_INVALID", "定时任务最多可指定 20 只 A 股。")
        supplied = payload.get("bound_symbols")
        named = {row["symbol"]: row["name"].strip() for row in supplied
                 if isinstance(row, Mapping) and isinstance(row.get("symbol"), str)
                 and isinstance(row.get("name"), str) and 0 < len(row["name"].strip()) <= 40
                 and not contains_sensitive_home_text(row["name"])} if isinstance(supplied, (list, tuple)) else {}
        bindings = {symbol: {"symbol": symbol, "name": named.get(symbol) or symbol, "source": "explicit"}
                    for symbol in dict.fromkeys(normalize_ashare_symbol(value) for value in symbols)}
    target_scope = payload.get("target_scope") or ("explicit" if bindings else "portfolio")
    if target_scope not in {"watchlist", "holdings", "explicit", "portfolio"}:
        raise LocalSandboxError("SANDBOX_TASK_SCOPE_INVALID", "请选择自选、持仓、指定标的或组合范围。")
    stamp = moment.isoformat()
    return {"task_id": f"TASK-{secrets.token_hex(4).upper()}", "name": name.strip(), "goal": goal.strip(),
            "target_scope": target_scope, "control_version": 1,
            "role_key": role, "auto_catch_up_after_close": tier == "research_only" and auto_catch_up,
            "schedule_kind": kind, "run_time": run_time, "run_date": run_date, "notify_weixin": notify,
            "weekday": weekday if kind == "weekly" else None,
            "interval_minutes": interval if kind == "intraday_interval" else None,
            "notify_desktop": desktop, "schedule_at": stamp, "last_run_slot": None,
            "missed_day": None, "missed_time": None,
            "execution_tier": tier, "max_amount_per_stock": max_amount,
            "max_position_pct": max_position_pct, "cooldown_seconds": cooldown_seconds,
            "read_only": tier == "research_only", "status": "ACTIVE", "created_at": stamp, "updated_at": stamp,
            "last_run_day": None, "last_run_at": None, "last_status": None, "last_summary": "",
            **({"symbols": list(bindings), "bound_symbols": list(bindings.values())} if bindings else {})}


def _account_task_symbols(team_store, state, sandbox_store=None, *, scope="portfolio"):
    positions = pending = ()
    if scope != "watchlist":
        store = sandbox_store or LocalSandboxStore(team_store.profile_root, team_store.account_id)
        with chat_projection():
            positions = store.status()["positions"]
            if scope == "portfolio":
                pending = store.pending_orders()
    bindings = {}
    watchlist = {} if scope == "holdings" else state.get("watchlist_items") or {}
    for source, rows in (("position", positions),
                         ("watchlist", watchlist.values()),
                         ("pending_order", pending)):
        for row in rows:
            symbol = row["symbol"]
            name = row.get("name")
            if symbol not in bindings:
                bindings[symbol] = {"symbol": symbol, "name": name or team_store._directory.lookup_name(symbol) or symbol,
                                    "source": source}
            elif name and bindings[symbol]["name"] == symbol:
                bindings[symbol]["name"] = name
    return list(bindings.values())


def _bound_task_symbols(team_store, state, task, sandbox_store=None):
    scope = task.get("target_scope")
    if scope in {"watchlist", "holdings"}:
        return _account_task_symbols(team_store, state, sandbox_store, scope=scope)
    if task.get("bound_symbols"):
        return task["bound_symbols"]
    if task.get("symbols"):
        return [{"symbol": symbol, "name": team_store._directory.lookup_name(symbol) or symbol,
                 "source": "explicit"} for symbol in task["symbols"]]
    return [] if scope == "explicit" else _account_task_symbols(team_store, state, sandbox_store)


def _brief_preview(bindings):
    names = "、".join(f"{row['name']}（{row['symbol']}）" for row in bindings)
    return [
        {"title": ADVISOR_HEADINGS[0], "summary": "3 只短线标的，并列出买入区间、止损和止盈"},
        {"title": ADVISOR_HEADINGS[1], "summary": (
            (names or "当前账户暂无持仓或自选，将按最新账户动态扫描")
            + "，每只给出 MA5、MA20、MA20 斜率、距 60 日高、明确结论和点位"
        )},
    ]


def _channel_health(channel):
    channel = channel or {}
    return {"weixin_bound": bool(channel.get("binding_key")), "weixin_ready": bool(channel.get("ready")),
            "webhook_configured": False, "fallback_enabled": True,
            **({"error": channel["error"]} if channel.get("error") else {})}


def _fallback_check_at(task, next_run):
    return (datetime.fromisoformat(next_run) + FALLBACK_DELAY).isoformat() if next_run and task["notify_weixin"] else None


def research_market_snapshot(item, *, terminal=None, quote_fetcher=None, include_intraday=False):
    """Use completed daily observations for levels and independently qualify a current quote."""
    from aq_next.market_terminal import MarketTerminalError
    from aq_next.quant_toolkit import _number, evaluate_holding_radar

    symbol = item["symbol"]
    daily = {}
    if terminal is not None:
        try:
            daily = terminal.read(symbol, interval="1d", limit=90)
        except MarketTerminalError as exc:
            daily = {"error": exc.code}
    bars = [bar for bar in daily.get("bars") or () if bar.get("completion_status") != "UNFINISHED"]
    provenance = daily.get("data") or {}
    source = provenance.get("upstream") or provenance.get("provider") or daily.get("source")
    try:
        radar = evaluate_holding_radar(symbol, bars, name=item.get("name") or "", source=source)
    except ValueError:
        bars = []
        daily = {"error": "INVALID_DAILY_BARS"}
        radar = evaluate_holding_radar(symbol, [], name=item.get("name") or "", source=source)
    if radar["high_60d_window"] != 60:
        radar.update(high_60d=None, distance_to_60d_high_pct=None)
    freshness = assess_market_freshness(source=source, observed_at=radar["observed_at"], max_age_seconds=7 * 86400)
    if (daily.get("freshness") or {}).get("freshness_status") in {"STALE", "UNKNOWN"}:
        freshness["freshness_status"] = daily["freshness"]["freshness_status"]
    if freshness["freshness_status"] != "FRESH":
        radar.update(action_stance="WATCH", buy_zone=None, stop_loss=None, take_profit=None)
    previous = _number(bars[-2].get("close")) if len(bars) >= 2 else None
    close = radar["latest_close"]
    daily_change = (close / previous - 1) * 100 if previous and close is not None else None
    radar.update(daily_change_pct=daily_change, freshness=freshness, market_error=daily.get("error"),
                 bar_count=len(bars),
                 last_price=None, change_pct=None, quote_source=None, quote_as_of=None)
    def current_quote(raw):
        quote = raw.get("quote") or raw
        price = _number(quote.get("last") or quote.get("last_price") or raw.get("price"))
        data = raw.get("data") or {}
        quote_source = raw.get("source") or data.get("upstream") or data.get("provider") or quote.get("source")
        as_of = quote.get("as_of") or quote.get("observed_at")
        grade = assess_market_freshness(source=quote_source, observed_at=as_of, max_age_seconds=120)
        if (not price or price <= 0 or grade["freshness_status"] != "FRESH" or raw.get("symbol", symbol) != symbol
                or (raw.get("freshness") or {}).get("freshness_status") in {"STALE", "UNKNOWN"}):
            return
        change = None if raw.get("interval") == "1m" else _number(quote.get("change_pct"))
        prev_close = _number(quote.get("prev_close"))
        if prev_close is None and bars:
            quote_day = _local_time(datetime.fromisoformat(grade["observed_at"])).date().isoformat()
            prev_close = next((_number(bar["close"]) for bar in reversed(bars)
                               if str(bar.get("time") or bar.get("date") or "")[:10] < quote_day), None)
        if change is None and prev_close:
            change = (price / prev_close - 1) * 100
        radar.update(last_price=price, change_pct=change, quote_source=quote_source, quote_as_of=as_of)

    if quote_fetcher is not None:
        try:
            current_quote(quote_fetcher(symbol) or {})
        except (OSError, MarketTerminalError, LocalSandboxError, ValueError) as exc:
            radar["quote_error"] = getattr(exc, "code", None) or type(exc).__name__
    if include_intraday and terminal is not None and radar["last_price"] is None:
        from aq_next.sandbox_execution_quote import exchange_session_open

        if exchange_session_open(_local_time(None)):
            try:
                current_quote(terminal.read(symbol, interval="1m", limit=20))
            except MarketTerminalError as exc:
                radar["quote_error"] = exc.code
    return radar


def format_research_market(row):
    def value(raw, suffix=""):
        return f"{raw:.2f}{suffix}" if raw is not None else "行情暂缺"

    zone = row["buy_zone"]
    zone_text = f"{zone['low']:.2f}–{zone['high']:.2f}" if zone else "暂无参考区间"
    stance = {"BUY_ZONE": "进入关注买区", "HOLD": "持有观察", "REDUCE": "减仓评估",
              "STOP_LOSS_WATCH": "止损观察", "WATCH": "继续观察"}[row["action_stance"]]
    grade = row["freshness"]["freshness_status"]
    detail = f"{row.get('source') or '来源未知'} {row.get('observed_at') or '日期未知'}"
    if grade != "FRESH":
        detail += " · 日线时效" + ("已过期" if grade == "STALE" else "未知")
    quote_note = f"（{row['quote_source']} {row['quote_as_of']}）" if row["last_price"] is not None else ""
    return (f"{row['name']}（{row['symbol']}）｜{stance}｜现价 {value(row['last_price'])}{quote_note}｜"
            f"实时涨跌 {value(row['change_pct'], '%')}｜最近收盘 {value(row['latest_close'])}｜"
            f"日线涨跌 {value(row['daily_change_pct'], '%')}｜MA5 {value(row['ma5'])}｜MA20 {value(row['ma20'])}｜"
            f"MA20 斜率 {value(row['ma20_slope_pct'], '%')}｜距 60 日高 {value(row['distance_to_60d_high_pct'], '%')}｜"
            f"参考买入区间 {zone_text}｜止损 {value(row['stop_loss'])}｜"
            f"止盈 {value((row['take_profit'] or {}).get('price'))}｜{detail}")


def compute_tier_quantity(*, side, price, sandbox, task, autopilot, symbol, requested=None, now=None,
                          held=None, pending_orders=(), estimate_fees):
    """Size a scheduled order under the dated board rule.

    Returns ``(quantity, reasons)``. ``quantity`` is 0 whenever any guardrail
    refuses, so the caller always degrades to a notify-only push instead of
    forcing an order through.
    """
    day = _local_time(now).date().isoformat() if now else sandbox.get("sandbox_day") or _local_time(None).date().isoformat()
    try:
        rule = quantity_rule_for(symbol, day, sandbox=True)
    except LedgerError:
        return 0, ["RISK_QUANTITY_INVALID"]
    if requested is not None and (type(requested) is not int or requested <= 0):
        return 0, ["RISK_QUANTITY_INVALID"]
    price_value = Decimal(str(price)) if price not in (None, "") else Decimal("0")
    if price_value <= 0:
        return 0, ["RISK_PRICE_MISSING"]
    if side == "SELL":
        available = int((held or {}).get("available_quantity") or 0)
        if available <= 0:
            return 0, ["RISK_T1_LOCKED" if (held or {}).get("t1_locked_quantity") else "RISK_INSUFFICIENT_SELLABLE"]
        wanted = available if requested is None else requested
        if wanted > available:
            return 0, ["RISK_INSUFFICIENT_SELLABLE"]
        if wanted > rule.maximum or (wanted != available and (
                wanted < rule.sell_minimum or (wanted - rule.sell_minimum) % rule.buy_step)):
            return 0, ["RISK_QUANTITY_INVALID"]
        return wanted, []
    equity = Decimal(str(sandbox.get("total_equity") or "0"))
    cash = Decimal(str(sandbox.get("available_cash") or "0"))
    held_value = Decimal(str((held or {}).get("market_value") or "0"))
    task_amount = task.get("max_amount_per_stock")
    task_pct = task.get("max_position_pct")
    global_amount = Decimal(str(autopilot.get("max_single_order_amount", 20000.0)))
    global_pct = Decimal(str(autopilot.get("max_position_pct", 25.0)))
    budget = min(cash, Decimal(str(task_amount))) if task_amount is not None else cash
    pct_cap = min(Decimal(str(task_pct)), global_pct) if task_pct else global_pct
    room_by_pos = max(Decimal("0"), equity * pct_cap / Decimal("100") - held_value)
    pending_value = sum(
        Decimal(str(order.get("limit_price") or "0"))
        * (int(order.get("quantity") or 0) - int(order.get("filled_quantity") or 0))
        for order in pending_orders
        if order.get("state") == "PENDING" and order.get("side") == "BUY"
        and order.get("symbol") == symbol
    )
    room_by_pos = max(Decimal("0"), room_by_pos - pending_value)
    if room_by_pos < price_value * rule.buy_minimum:
        return 0, ["RISK_POSITION_LIMIT_EXCEEDED"]
    if requested is not None and requested < rule.buy_minimum:
        return 0, ["RISK_QUANTITY_INVALID"]
    ceiling = min(rule.maximum, requested or rule.maximum, int(min(room_by_pos, global_amount, budget) // price_value))
    quantity = ceiling - (ceiling - rule.buy_minimum) % rule.buy_step
    while quantity >= rule.buy_minimum:
        value = quantity * price_value
        if value + estimate_fees("BUY", value)["total"] <= budget:
            return quantity, []
        quantity -= rule.buy_step
    return 0, ["RISK_INSUFFICIENT_BUDGET"]


def _result_market_freshness(result, now):
    """Project supplied observation evidence; None means legacy evidence is absent."""
    records = []
    for key in ("market_freshness", "freshness", "price_evidence"):
        if key not in result:
            continue
        raw = result[key]
        if isinstance(raw, Mapping):
            records.extend([raw] if any(k in raw for k in ("source", "observed_at", "freshness_status"))
                           else list(raw.values()) or [None])
        elif not (key == "freshness" and isinstance(raw, str)):
            records.extend(raw or [None] if isinstance(raw, list) else [None])
    if (isinstance(result.get("freshness"), str)
            or any(key in result for key in ("source", "observed_at", "as_of", "event_time", "freshness_status"))):
        records.append(result)
    prices = result.get("verified_prices")
    if isinstance(prices, Mapping):
        records.extend(value for value in prices.values() if isinstance(value, Mapping))
    if not records:
        return None
    projected = []
    for record in records:
        row = record if isinstance(record, Mapping) else {}
        freshness = row.get("freshness")
        status = row.get("freshness_status", freshness if isinstance(freshness, str) else "FRESH")
        item = assess_market_freshness(
            source=_safe_text(row.get("source") or row.get("provider_id"), 180),
            observed_at=row.get("observed_at") or row.get("as_of") or row.get("event_time"), now=now,
            max_age_seconds=60,
        )
        if item["freshness_status"] == "FRESH" and status != "FRESH":
            item["freshness_status"] = "STALE" if status == "STALE" else "UNKNOWN"
        projected.append(item)
    oldest = max(projected, key=lambda row: row["age_seconds"] if row["age_seconds"] is not None else float("inf"))
    return {"source": ", ".join(dict.fromkeys(row["source"] for row in projected if row["source"])) or None,
            "observed_at": oldest["observed_at"], "age_seconds": oldest["age_seconds"],
            "freshness_status": summarize_freshness_records(projected)}


def tier_risk_gate(*, tier, task, sandbox, autopilot, sandbox_state, now_dt, quote, team_state=None, side="BUY"):
    """Global guardrails that degrade a trading tier to a notify-only push."""
    if autopilot.get("circuit_tripped_at"):
        return ["RISK_DRAWDOWN_CIRCUIT"]
    today = now_dt.date().isoformat()
    daily_counts = None
    if isinstance(team_state, Mapping) and "daily_auto_trades" in team_state:
        daily_counts = team_state.get("daily_auto_trades")
    elif isinstance(sandbox_state, Mapping):
        daily_counts = sandbox_state.get("daily_auto_trades")
    used = int((daily_counts or {}).get(today, 0))
    if used >= int(autopilot.get("max_daily_auto_trades", 5)):
        return ["RISK_DAILY_TRADE_LIMIT_REACHED"]
    if tier in {"notify_then_auto_cooldown", "notify_then_auto_immediate"}:
        task_freshness = _result_market_freshness(task, now_dt)
        quote = _unpack_execution_quote(quote)
        quote_freshness = (_result_market_freshness({**quote, "source": quote.get("source") or quote.get("provider_id")}, now_dt)
                           if isinstance(quote, Mapping)
                           else assess_market_freshness(source=getattr(quote, "source", None),
                                                        observed_at=getattr(quote, "as_of", None),
                                                        now=now_dt, max_age_seconds=60)
                           if quote is not None else None)
        if quote_freshness is None:
            return ["RISK_QUOTE_UNAVAILABLE"]
        for evidence in (quote_freshness, task_freshness):
            if evidence is not None and evidence["freshness_status"] != "FRESH":
                return ["RISK_QUOTE_UNAVAILABLE"]
    if _extract_quote_price(quote, side) is None:
        return ["RISK_QUOTE_UNAVAILABLE"]
    return []


def execute_task_tier(team_store, task, *, run_summary, sandbox_store=None, quote_fetcher=None,
                      pending_orders=None, now=None, origin_channel="background", origin_mode="scheduled",
                      prefer_quote_price=False, task_control_version=None, run_id=None):
    """Carry out the tier of a finished run: push, propose, cooldown or trade.

    Returns a dict describing what actually happened; ``read_only`` is False only
    when a tier-2/3/4 side effect was recorded. Degrading is a normal outcome,
    never an exception: the research push is still the deliverable.
    """
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore  # noqa: F401

    tier = tier_of_task(task)
    moment = _local_time(now)
    outcome = {"tier": tier, "label": _tier_label(tier), "status": "NOTIFIED",
               "summary": run_summary, "read_only": True}
    market_freshness = _result_market_freshness(task, moment)
    if market_freshness is not None:
        outcome["market_freshness"] = market_freshness
    if tier == "research_only" or sandbox_store is None:
        return outcome
    with team_store._lock, sandbox_store._lock:
        sandbox_state = sandbox_store.status()
        team_state = team_store._load_unlocked()
        autopilot = team_state["autopilot"]
        if pending_orders is None:
            pending_orders = (sandbox_store._load_unlocked() or {}).get("orders", ())
    target = task.get("run_decision") or {}
    symbol = normalize_ashare_code_or_symbol(target.get("symbol")) if isinstance(target, Mapping) else None
    if not symbol or target.get("action") not in {"BUY", "SELL", "EXIT"}:
        outcome.update(status="NO_TRADEABLE_DECISION")
        return outcome
    decision = {**target, "symbol": symbol}
    quote = None
    if quote_fetcher is not None:
        try:
            quote = _unpack_execution_quote(quote_fetcher(symbol))
        except Exception:
            quote = None
    if quote is None and tier == "proposal_confirm":
        quote = {"last_price": target.get("suggested_price")}
    side = "SELL" if target["action"] in {"SELL", "EXIT"} else "BUY"
    fetched_price = _extract_quote_price(quote, side)
    if fetched_price is not None and prefer_quote_price:
        decision["suggested_price"] = fetched_price
    from aq_next.local_sandbox_paper import estimate_ashare_fees

    plan = _execution_plan(task=task, sandbox=sandbox_state, autopilot=autopilot,
                           sandbox_state=sandbox_state, team_state=team_state, quote=quote,
                           estimate_fees=partial(estimate_ashare_fees, symbol=symbol, target_date=moment.date().isoformat()),
                           decision=decision, now_dt=moment,
                           pending_orders=pending_orders)
    if plan["status"] != "READY":
        outcome.update(status="DEGRADED", reasons=plan["reasons"],
                       degraded_reason=degradation_reason(plan["reasons"]))
        if ("RISK_QUOTE_UNAVAILABLE" in plan["reasons"] and tier != "proposal_confirm"
                and market_freshness is not None and market_freshness["freshness_status"] != "FRESH"):
            outcome["degraded_reason"] = f"行情新鲜度不合格：{market_freshness['freshness_status']}"
        return outcome
    order = {"symbol": plan["symbol"], "side": plan["side"], "quantity": plan["quantity"],
             "limit_price": plan["limit_price"], "reference_price": plan["limit_price"]}
    order_text = (f"{'买入' if plan['side'] == 'BUY' else '卖出'} {plan['symbol']} "
                  f"{plan['quantity']} 股 @ ¥{plan['limit_price']}")
    if tier == "proposal_confirm":
        proposal = {**order, "proposal_id": f"PROP-{secrets.token_hex(5)}", "status": "PENDING",
                    "trigger": "SCHEDULED_TASK", "task_id": task["task_id"],
                    "origin_channel": str(origin_channel or "background"),
                    "origin_mode": str(origin_mode or "scheduled"),
                    "created_at": moment.isoformat(), "rationale": run_summary[:800]}
        with team_store._lock:
            if run_id and not _task_run_still_current(team_store, task, task_control_version, run_id):
                return _stopped_task_outcome(outcome)
            team_store.stage_task_proposal(proposal)
        outcome.update(status="PROPOSAL_STAGED", read_only=False, proposal=proposal,
                       summary=f"{run_summary}\n\n\u5df2\u751f\u6210\u5f85\u5ba1\u63d0\u6848 {proposal['proposal_id']}\uff1a{order_text}\u3002"
                               "\u56de\u590d\u300c\u786e\u8ba4\u300d\u6216\u56de\u684c\u9762\u70b9\u300c\u6279\u51c6\u300d\u540e\u624d\u4e0b\u6a21\u62df\u5355\u3002")
        return outcome
    if tier == "notify_then_auto_cooldown":
        seconds = int(task.get("cooldown_seconds") or DEFAULT_COOLDOWN_SECONDS)
        expires = moment + timedelta(seconds=seconds)
        cooldown = add_cooldown(team_store, task_id=task["task_id"], order=order,
                                expires_at=expires,
                                summary=f"\u51b7\u9759\u671f\u9884\u544a\uff1a{order_text}",
                                origin_channel=origin_channel, origin_mode=origin_mode,
                                market_freshness=market_freshness,
                                standalone="status" not in task,
                                task_control_version=task.get("control_version") if run_id is None else task_control_version,
                                run_id=run_id)
        if cooldown is None:
            return _stopped_task_outcome(outcome)
        outcome.update(status="COOLDOWN_PENDING", read_only=False, cooldown=cooldown,
                       summary=(f"{run_summary}\n\n\u4ea4\u6613\u9884\u544a\uff1a{order_text}\u3002"
                                f"{seconds} \u79d2\u540e\u81ea\u52a8\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\uff08\u622a\u81f3 {expires:%H:%M:%S}\uff09\u3002"
                                f"回复「拦截」，本次即不提交。冷静期编号 {cooldown['cooldown_id']}。"))
        return outcome
    # Tier 4: announce once, then submit immediately.
    try:
        with team_store._lock:
            if run_id and not _task_run_still_current(team_store, task, task_control_version, run_id):
                return _stopped_task_outcome(outcome)
            execution = team_store.submit_auto_order_if_allowed(
                sandbox_store, {"command_key": f"sched-{task['task_id']}-{moment:%Y%m%d%H%M%S}",
                                **order, "execution_mode": "IMMEDIATE_OR_PENDING"},
                symbol=plan["symbol"], trigger="SCHEDULED_TASK", explicit_auto=True, now_dt=moment,
            )
    except LocalSandboxError as exc:
        if exc.code != "RISK_DAILY_TRADE_LIMIT_REACHED":
            raise
        reasons = [exc.code]
        outcome.update(status="DEGRADED", reasons=reasons, degraded_reason=degradation_reason(reasons))
        return outcome
    outcome.update(status="AUTO_SUBMITTED", read_only=False, execution=execution,
                   summary=f"{run_summary}\n\n\u5df2\u63a8\u9001\u544a\u77e5\u5e76\u7acb\u5373\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\uff1a{order_text}\u3002")
    return outcome


def _run_is_finalizing(state, task, run_id):
    return any(row["run_id"] == run_id and row["status"] == "COMPLETED" and not row.get("tier_outcome")
               and (row.get("origin_mode") == "run_now" or task.get("last_scheduled_run_id") == run_id)
               for row in state["scheduled_task_runs"])


def _task_run_still_current(team_store, task, control_version, run_id):
    state = team_store._load_unlocked()
    current = _find_task(state["scheduled_tasks"], task["task_id"])
    return (current is not None and current.get("control_version", 0) == control_version
            and not _cooldown_parent_paused(current) and _run_is_finalizing(state, current, run_id))


def _stopped_task_outcome(outcome):
    reason = "父任务已暂停或变更，未执行本次模拟委托操作。"
    return {**outcome, "status": "DEGRADED", "reasons": [reason], "degraded_reason": reason}


def _slot(day: date, value: str) -> datetime:
    return datetime.combine(day, time.fromisoformat(value), tzinfo=_SHANGHAI)


def _slots(task, day, profile_root):
    kind = task["schedule_kind"]
    if kind == "once" and task["run_date"] != day.isoformat():
        return
    if kind == "weekly" and day.weekday() != task["weekday"]:
        return
    if kind in {"trading_days", "intraday_interval"} and trading_day(day, profile_root) is not True:
        return
    if kind == "intraday_interval":
        interval = timedelta(minutes=task["interval_minutes"])
        for opening, closing in (("09:30", "11:30"), ("13:00", "15:00")):
            slot, end = _slot(day, opening), _slot(day, closing)
            while slot < end:
                yield slot, min(_DUE_WINDOW, interval, end - slot)
                slot += interval
    else:
        yield _slot(day, task["run_time"]), _DUE_WINDOW


def _handled(task, slot):
    if task.get("last_run_slot"):
        return task["last_run_slot"] >= slot.isoformat()
    return task.get("last_run_day") == slot.date().isoformat()


def _candidate(task, moment, profile_root, *, look_back=False):
    if task["status"] not in {"ACTIVE", "MISSED"} or _busy(task, moment):
        return None, None
    kind = task["schedule_kind"]
    day = date.fromisoformat(task["run_date"]) if kind == "once" else moment.date()
    slot, missed = _candidate_for_day(task, day, moment, profile_root)
    if slot or missed or not look_back or kind == "once" or task["status"] != "ACTIVE":
        return slot, missed
    if kind in {"trading_days", "intraday_interval"}:
        previous = adjacent_trading_day(day, -1, profile_root)
    elif kind == "weekly":
        previous = day - timedelta(days=(day.weekday() - task["weekday"] - 1) % 7 + 1)
    else:
        previous = day - timedelta(days=1)
    if previous is None or previous.isoformat() < (task.get("last_run_day") or ""):
        return None, None
    return _candidate_for_day(task, previous, moment, profile_root)


def _candidate_for_day(task, day, moment, profile_root):
    since = datetime.fromisoformat(task.get("schedule_at") or task["created_at"])
    missed = None
    for slot, window in _slots(task, day, profile_root):
        if _handled(task, slot) or since >= slot + window or moment < slot:
            continue
        if moment < slot + window:
            if task["status"] == "ACTIVE" or (
                task.get("missed_day"), task.get("missed_time")
            ) == (slot.date().isoformat(), slot.strftime("%H:%M")):
                return slot, None
        elif task["status"] == "ACTIVE":
            missed = slot
    return None, missed


def is_scheduled_task_due(task: Mapping[str, Any], moment: datetime, profile_root) -> bool:
    return _candidate(task, moment, profile_root)[0] is not None


def should_poll_scheduled_task(task, moment, profile_root):
    return any(_candidate(task, moment, profile_root))


def _next_run_at(task, moment, profile_root) -> str | None:
    if task["status"] != "ACTIVE":
        return None
    kind = task["schedule_kind"]
    day = date.fromisoformat(task["run_date"]) if kind == "once" else moment.date()
    for _ in range(8):
        for slot, window in _slots(task, day, profile_root):
            if not _handled(task, slot) and moment < slot + window:
                return max(slot, moment).isoformat()
        if kind == "once":
            break
        if kind in {"trading_days", "intraday_interval"}:
            day = next_trading_day(day, profile_root)
            if day is None:
                break
        else:
            day += timedelta(days=1)
    return None


def retain_task_runs(runs):
    counts, retained = {}, []
    for run in reversed(runs):
        task_id = run["task_id"]
        counts[task_id] = counts.get(task_id, 0) + 1
        if counts[task_id] <= 10:
            retained.append(run)
        if len(retained) == MAX_TASK_RUNS:
            break
    return list(reversed(retained))


def _busy(task, moment) -> bool:
    return (task["last_status"] == "RUNNING"
            and moment < datetime.fromisoformat(task["last_run_at"]) + _RUN_LEASE)


def _save(team_store, state):
    state["version"] += 1
    # This state-only update shares the existing store lock and atomic replace.
    team_store.dir_path.mkdir(parents=True, exist_ok=True)
    team_store._write_state_unlocked(state)


def message_parts(text, limit=1600):
    """Prefer paragraph and sentence boundaries while preserving the entire reply."""
    while len(text) > limit:
        end = -1
        start = max(limit // 2, len(text) - limit) if len(text) <= limit * 2 else limit // 2
        for separators in ("\n", "。！？；", "，、 "):
            end = max(text.rfind(separator, start, limit) for separator in separators)
            if end >= 0:
                break
        cut = end + 1 if end >= 0 else limit
        yield text[:cut]
        text = text[cut:]
    if text:
        yield text


def scheduled_delivery_parts(run):
    """Keep actionable event IDs and give each report segment its own ACK."""
    outcome = run.get("tier_outcome") or {}
    cooldown = (outcome.get("cooldown") or {}).get("cooldown_id")
    if cooldown:
        return {"COOLDOWN-" + cooldown: run["summary"]}
    proposal = (outcome.get("proposal") or {}).get("proposal_id")
    if proposal and outcome.get("status") == "PROPOSAL_STAGED":
        return {proposal: run["summary"]}
    event_id = "TASKRUN-" + run["run_id"]
    if not run.get("advisor_brief") and len(run["summary"]) <= 1600:
        return {event_id: run["summary"]}
    sections = advisor_brief_parts(run["summary"]) if run.get("advisor_brief") else (run["summary"],)
    parts = (part for section in sections for part in message_parts(section))
    return {event_id if number == 1 else f"{event_id}-{number}": part for number, part in enumerate(parts, 1)}


def acknowledge_scheduled_delivery(team_store, event_id, *, error=None, fallback_only=False):
    with team_store._lock:
        state = team_store._load_unlocked()
        for run in reversed(state["scheduled_task_runs"]):
            if run.get("delivery_status") not in {"PENDING", "FAILED", "FALLBACK_SENT"} or not run.get("delivery_ready"):
                continue
            parts = set(run.get("reply_delivery_ids") or scheduled_delivery_parts(run))
            if event_id not in parts:
                continue
            if error:
                if run["delivery_status"] != "FALLBACK_SENT":
                    run["delivery_status"] = "FAILED"
                run["delivery_error"] = error
                _save(team_store, state)
                return
            acknowledged = run.get("delivery_acknowledged") or []
            if event_id not in acknowledged:
                run["delivery_acknowledged"] = [*acknowledged, event_id]
                if fallback_only:
                    run["fallback_part_acknowledged"] = True
                if parts <= set(run["delivery_acknowledged"]):
                    run["delivered_at"] = _local_time(None).isoformat()
                    run.pop("delivery_error", None)
                    if run["delivery_status"] in {"PENDING", "FAILED"}:
                        run["delivery_status"] = "DELIVERED"
                    elif run.get("fallback_delivery_status") == "PENDING":
                        run.update(fallback_delivery_status="SUPERSEDED", fallback_error=None)
                        if run.get("fallback_part_acknowledged"):
                            run.update(fallback_delivery_status="DELIVERED", fallback_delivered_at=run["delivered_at"])
                _save(team_store, state)
            return


def register_scheduled_reply(team_store, run_id, delivery_ids):
    with team_store._lock:
        state = team_store._load_unlocked()
        run = next(row for row in state["scheduled_task_runs"] if row["run_id"] == run_id)
        run["reply_delivery_ids"] = list(delivery_ids)
        _save(team_store, state)


def check_scheduled_delivery_fallbacks(team_store, *, now=None, weixin_channel=None):
    moment = _local_time(now)
    sent = []
    with team_store._lock:
        state = team_store._load_unlocked()
        for run in state["scheduled_task_runs"]:
            deadline = run.get("fallback_check_at")
            if (run.get("delivery_status") not in {"PENDING", "FAILED"} or not deadline
                    or moment < datetime.fromisoformat(deadline)):
                continue
            received = set(run.get("delivery_acknowledged") or ())
            remaining = [text for event, text in scheduled_delivery_parts(run).items() if event not in received]
            if not remaining:
                continue
            summary = "\n".join([f"【桌面备用补发】{run['task_name']}", *remaining])
            if not run.get("delivery_ready"):
                summary += "\n结果已留存，后续执行状态请在桌面核对。"
            target = run.get("weixin_binding_key")
            if "weixin_binding_key" not in run and weixin_channel:
                target = weixin_channel.get("binding_key")
            ready = bool(target and (weixin_channel is None and run.get("weixin_ready")
                                     or weixin_channel and weixin_channel.get("ready")
                                     and target == weixin_channel.get("binding_key")))
            run.update(delivery_status="FALLBACK_SENT", fallback_sent_at=moment.isoformat(),
                       fallback_summary=summary, notify_desktop=True,
                       fallback_key=f"{run['run_id']}:fallback", fallback_binding_key=target,
                       fallback_channel="weixin_direct" if target else None,
                       fallback_delivery_status="PENDING" if target else "UNAVAILABLE",
                       fallback_error=None if ready else "WEIXIN_FALLBACK_CHANNEL_UNAVAILABLE")
            task = _find_task(state["scheduled_tasks"], run["task_id"])
            if task and task["last_run_at"] == run["executed_at"]:
                task["last_summary"] = summary
            team_store._append_activity_unlocked(state, "SCHEDULED_DELIVERY_FALLBACK", summary,
                                                 detail={"run_id": run["run_id"]})
            sent.append(run["run_id"])
        if sent:
            _save(team_store, state)
    return sent


def record_scheduled_fallback_delivery(team_store, fallback_key, *, delivered=False, error=None):
    with team_store._lock:
        state = team_store._load_unlocked()
        for run in state["scheduled_task_runs"]:
            if run.get("fallback_key") == fallback_key and run.get("fallback_delivery_status") == "PENDING":
                run["fallback_error"] = error
                if delivered:
                    run.update(fallback_delivery_status="DELIVERED", fallback_delivered_at=_local_time(None).isoformat())
                _save(team_store, state)
                return


def _arm_delivery_fallback(team_store, run, moment=None):
    if run.get("delivery_status") not in {"PENDING", "FAILED"} or not run.get("fallback_check_at"):
        return
    due = datetime.fromisoformat(run["fallback_check_at"])

    def check_delivery():
        try:
            check_scheduled_delivery_fallbacks(team_store)
        finally:
            with _FALLBACK_TIMERS_LOCK:
                _ACTIVE_FALLBACK_TIMERS.discard(timer)

    timer = Timer(max(0, (due - _local_time(moment)).total_seconds()), check_delivery)
    timer.daemon = True
    timer.profile_root = team_store.profile_root
    with _FALLBACK_TIMERS_LOCK:
        if timer.profile_root in _CLOSED_FALLBACK_PROFILES:
            return
        _ACTIVE_FALLBACK_TIMERS.add(timer)
        try:
            timer.start()
        except RuntimeError:
            _ACTIVE_FALLBACK_TIMERS.discard(timer)
            raise


def enable_delivery_fallbacks(profile_root) -> None:
    """Allow timers when a profile owner opens."""
    root = Path(profile_root).resolve()
    with _FALLBACK_TIMERS_LOCK:
        _CLOSED_FALLBACK_PROFILES.discard(root)


def cancel_all_delivery_fallbacks(*, profile_root=None, timeout: float = 15.0) -> bool:
    """Cancel timers and, for a closing profile, prevent registration until reopen."""
    root = Path(profile_root).resolve() if profile_root is not None else None
    deadline = clock.monotonic() + timeout
    with _FALLBACK_TIMERS_LOCK:
        if root is not None:
            _CLOSED_FALLBACK_PROFILES.add(root)
        timers = tuple(timer for timer in _ACTIVE_FALLBACK_TIMERS if root is None or timer.profile_root == root)
        for timer in timers:
            timer.cancel()
    for timer in timers:
        timer.join(timeout=max(0.0, deadline - clock.monotonic()))
    with _FALLBACK_TIMERS_LOCK:
        _ACTIVE_FALLBACK_TIMERS.difference_update(timer for timer in timers if not timer.is_alive())
        return not any(root is None or timer.profile_root == root for timer in _ACTIVE_FALLBACK_TIMERS)


def resume_scheduled_delivery_fallbacks(team_store, *, now=None):
    moment = _local_time(now)
    check_scheduled_delivery_fallbacks(team_store, now=moment)
    with team_store._lock:
        runs = team_store._load_unlocked()["scheduled_task_runs"]
    for run in runs:
        _arm_delivery_fallback(team_store, run, moment)


def _set_task_paused(team_store, state, task, moment, *, paused):
    task.update(status="PAUSED" if paused else "ACTIVE", updated_at=moment.isoformat(),
                control_version=task.get("control_version", 0) + 1)
    task.pop("paused_after_once", None)
    if paused:
        _cancel_task_cooldowns(team_store, state, task, moment)
        return
    if task["schedule_kind"] == "once":
        slot = _slot(date.fromisoformat(task["run_date"]), task["run_time"])
        if _handled(task, slot):
            task["status"] = "PAUSED"
            return
        if moment >= slot + _DUE_WINDOW:
            if task.get("missed_day") == slot.date().isoformat() and task.get("missed_time") == task["run_time"]:
                task["status"] = "MISSED"
            else:
                _record_missed_task(state, task, moment, slot)
                state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"])
            return
    if task.get("missed_day"):
        task.update(schedule_at=moment.isoformat(), missed_day=None, missed_time=None)


def _task_resume_label(task):
    return {"MISSED": "原运行窗口已过，可补跑或重新指定未来时间",
            "PAUSED": "本次运行已处理，请重新指定未来时间"}.get(task["status"], "已恢复")


def _cancel_task_cooldowns(team_store, state, task, moment):
    for cooldown in state.get("scheduled_cooldowns") or ():
        if cooldown["task_id"] == task["task_id"] and cooldown["status"] == "PENDING":
            _cancel_pending_cooldown(team_store, state, cooldown, moment)


def manage_scheduled_tasks(team_store, payload: Mapping[str, Any], *, run_agent=None,
                           sandbox_store=None, quote_fetcher=None,
                           origin_channel: str = "desktop",
                           now: datetime | None = None, weixin_channel=None) -> dict[str, Any]:
    action = payload.get("action", "list")
    moment = _local_time(now)
    task_id = str(payload.get("task_id") or "").strip().upper()
    result = {"ok": True, "kind": "SCHEDULED_TASK", "action": action}
    sentence = payload.get("sentence")
    if (action == "create" and isinstance(sentence, str) and sentence.strip()
            and payload.get("run_date") in (None, "") and payload.get("schedule_kind") in (None, "")):
        parsed = parse_scheduled_task_command(sentence, now=moment, profile_root=team_store.profile_root)
        if parsed is None or parsed["action"] != "create":
            raise LocalSandboxError("SANDBOX_TASK_SCHEDULE_INVALID", "请描述要创建的定时任务及运行时间。")
        schedule = ("schedule_kind", "run_date", "run_time", "weekday", "interval_minutes")
        payload = {**parsed, **payload, **{key: parsed.get(key) for key in schedule}}
    if action == "create" and (origin_channel == "weixin" or _NO_WEIXIN.search(str(payload.get("goal") or ""))):
        no_weixin = _NO_WEIXIN.search(f"{sentence or ''} {payload.get('goal') or ''}")
        payload = {**payload, "notify_weixin": False if no_weixin else payload.get("notify_weixin", True)}
    if action == "list" or action == "runs" and not payload.get("today_only"):
        check_scheduled_delivery_fallbacks(team_store, now=moment, weixin_channel=weixin_channel)
    if action in {"run_now", "catch_up"}:
        if run_agent is None:
            raise LocalSandboxError("SANDBOX_TASK_RUNNER_UNAVAILABLE", "当前无法运行研判任务，请稍后再试。")
        task, run = _run_task(
            team_store, task_id, run_agent, moment, mode=action,
            origin_channel=origin_channel,
        )
        run = _finalize_task_run(
            team_store, task, run, sandbox_store=sandbox_store, quote_fetcher=quote_fetcher,
            moment=moment, mode=action, origin_channel=origin_channel,
        )
        if task and task.get("task_id"):
            team_store.update_shared_context({
                "last_task_id": task["task_id"],
                "last_task_at": _local_time(None).isoformat(),
                "last_entity_type": "task",
            })
        outcome = run.get("tier_outcome") or {}
        extra = {}
        if outcome:
            extra["tier_outcome"] = outcome
        if isinstance(outcome.get("cooldown"), dict):
            extra["cooldown"] = outcome["cooldown"]
        if isinstance(outcome.get("proposal"), dict):
            extra["proposal"] = outcome["proposal"]
        return {**result, **extra, "ok": run["status"] == "COMPLETED", "task": task, "run": run, "summary": run["summary"]}
    before = None
    with team_store._lock:
        state = team_store._load_unlocked()
        tasks = state["scheduled_tasks"]
        if payload.get("all_tasks") and action in {"pause", "resume", "delete"}:
            if action == "delete":
                return {**result, "summary": "批量删除需要逐项确认。请发送要删除的任务名称或编号。"}
            if action == "pause":
                pending = {row["task_id"] for row in state.get("scheduled_cooldowns") or ()
                           if row["status"] == "PENDING"}
                finalizing = {(row["task_id"], row["executed_at"]) for row in state["scheduled_task_runs"]
                              if row["status"] == "COMPLETED" and not row.get("tier_outcome")}
                in_flight = {row["task_id"] for row in state["scheduled_task_runs"]
                             if row.get("origin_mode") in {"run_now", "catch_up", "startup_catch_up"} and (
                                 row["status"] == "RUNNING" or (row["task_id"], row["executed_at"]) in finalizing
                             )}
                affected = [row for row in tasks if (
                    row["status"] == "ACTIVE" or row["task_id"] in pending | in_flight
                    or row["status"] == "MISSED"
                    or row.get("paused_after_once") and (row["task_id"], row["last_run_at"]) in finalizing
                )]
            else:
                affected = [row for row in tasks if row["status"] == "PAUSED" and not row.get("paused_after_once")]
            for row in affected:
                _set_task_paused(team_store, state, row, moment, paused=action == "pause")
            if affected:
                _save(team_store, state)
            empty = "当前没有活跃的定时任务。" if action == "pause" else "当前没有可恢复的已暂停定时任务。"
            return {**result, "tasks": affected, "summary": "\n".join(
                f"{'已暂停' if action == 'pause' else _task_resume_label(row)} · {row['task_id']} · {row['name']}"
                for row in affected
            ) or empty}
        if action == "runs":
            runs = [
                run for run in state["scheduled_task_runs"] if not task_id or run["task_id"] == task_id
            ]
            if not payload.get("today_only"):
                return {**result, "runs": runs}
            runs = [run for run in runs if _local_time(datetime.fromisoformat(run["executed_at"])).date() == moment.date()]
            lines = [f"{run['executed_at']} · {run['task_id']} · {run['status']} · {run.get('summary') or run.get('detail') or ''}"
                     for run in reversed(runs)]
            return {**result, "read_only": True, "runs": runs,
                    "summary": "今日定时任务执行记录：\n" + "\n".join(lines) if lines else "今日暂无执行记录。"}
        if action == "list":
            frequencies = {"trading_days": "交易日", "daily": "自然日", "weekly": "每周",
                           "intraday_interval": "盘中间隔"}
            statuses = {"ACTIVE": "启用", "PAUSED": "暂停", "MISSED": "漏跑", "FAILED": "失败"}
            lines = [f"{row['task_id']} · {row['name']} · "
                     f"{frequencies.get(row['schedule_kind'], row['run_date'])} {row['run_time'] or ''} · "
                     f"{statuses.get(row['status'], row['status'])}" for row in tasks]
            latest = {}
            for run in state["scheduled_task_runs"]:
                prior = latest.get(run["task_id"])
                if prior is None or run["executed_at"] >= prior["executed_at"]:
                    latest[run["task_id"]] = run
            projected = []
            for task in tasks:
                next_run = _next_run_at(task, moment, team_store.profile_root)
                bindings = _bound_task_symbols(team_store, state, task, sandbox_store)
                fallback_at = _fallback_check_at(task, next_run)
                run = latest.get(task["task_id"])
                projected.append({
                    **task, "role_key": resolve_task_role_key(task), "next_run_at": next_run,
                    "expected_fallback_check_at": fallback_at, "fallback_check_at": fallback_at,
                    "bound_symbols": bindings,
                    "latest_run": {"delivery_status": None, **run} if run else None,
                    "preview_sections": _brief_preview(bindings) if _advisor_brief(task) else
                    [{"title": "任务目标", "summary": task["goal"]}],
                })
            return {**result, "tasks": projected, "channel_health": _channel_health(weixin_channel),
                    "runs": state["scheduled_task_runs"],
                    "summary": "\n".join(lines) if tasks else "还没有定时自动化任务。"}
        if action == "create":
            if len(tasks) >= MAX_TASKS:
                raise LocalSandboxError("SANDBOX_TASK_LIMIT_REACHED", "最多保留 20 条定时任务。")
            goal = str(payload.get("goal") or "")
            trade_goal = _TRADE_GOAL.search(goal)
            if payload.get("ask_tier") is True and (
                tier_of_task(payload) != "research_only"
                or trade_goal and "execution_tier" in payload
            ):
                return confirm_task_creation(team_store, payload, now=moment)
            if payload.get("ask_tier") is True and "execution_tier" not in payload \
                    and (trade_goal or not _EXPLICIT_RESEARCH.search(goal)):
                # Conversation entry that never named a tier: ask instead of
                # guessing which tier may move money (see resolve_pending_wizard).
                # A direct API/function call keeps creating immediately, and so
                # does a goal that already reads as pure research.
                duplicate = find_duplicate_task(tasks, payload)
                open_wizard(team_store, payload, duplicate=duplicate)
                summary = wizard_prompt(team_store, payload, duplicate=duplicate)
                if payload.get("notify_weixin") and not _channel_health(weixin_channel)["weixin_bound"]:
                    summary += "\n若要在微信接收，请先在桌面设置中绑定个人微信。"
                return {**result, "ok": True, "kind": "SCHEDULE_WIZARD", "pending": True,
                        "duplicate": duplicate, "tier": "research_only", "summary": summary,
                        "command": dict(payload)}
            task = _new_task(payload, moment)
            if (_advisor_brief(task) or task.get("symbols")) and task["target_scope"] not in {"watchlist", "holdings"}:
                bindings = _bound_task_symbols(team_store, state, task, sandbox_store)
                if task.get("symbols"):
                    bindings = [
                        {**row, "name": (team_store._directory.lookup_name(row["symbol"]) or row["name"])
                         if row["name"] == row["symbol"] else row["name"]} for row in bindings
                    ]
                task.update(bound_symbols=bindings, symbols=[row["symbol"] for row in bindings])
            if task["notify_weixin"] and weixin_channel and weixin_channel.get("binding_key"):
                task.update(weixin_binding_key=weixin_channel["binding_key"], weixin_ready=bool(weixin_channel.get("ready")))
            while any(row["task_id"] == task["task_id"] for row in tasks):
                task["task_id"] = f"TASK-{secrets.token_hex(4).upper()}"
            tasks.append(task)
        elif action in ("pause", "resume", "delete", "update", "dismiss_missed"):
            task = _find_task(tasks, task_id, required=True)
            before = dict(task)
            if _busy(task, moment) and action != "pause":
                raise LocalSandboxError("SANDBOX_TASK_ALREADY_RUNNING", "这个定时任务正在运行，请稍后查看结果。")
            if action == "delete" and payload.get("ask_confirmation"):
                card = scheduled_task_card(team_store, task, moment, action="delete", pending=True)
                return {**result, "kind": "ACTION_CONFIRM", "action": "scheduled_task_confirm",
                        "requires_explicit_confirmation": True, "command": {"action": "delete", "task_id": task_id},
                        "task_card": card, "summary": card["summary"]}
            if action == "delete":
                tasks.remove(task)
            elif action == "update":
                schedule_fields = ("schedule_kind", "run_time", "run_date", "weekday", "interval_minutes")
                fields = (*schedule_fields, "name", "goal", "notify_weixin", "notify_desktop", "role_key",
                          "auto_catch_up_after_close", "target_scope")
                merged = {**task, **{key: payload[key] for key in fields if key in payload}}
                # Changing tier/caps rewrites the guardrails, not the schedule.
                merged.update({key: payload[key] for key in ("execution_tier", "max_amount_per_stock",
                                                             "max_position_pct", "cooldown_seconds")
                               if key in payload})
                if "auto_catch_up_after_close" not in payload and (
                    tier_of_task(task) != tier_of_task(merged)
                    or resolve_task_role_key(task) != resolve_task_role_key(merged)
                ):
                    merged.pop("auto_catch_up_after_close", None)
                edited = _new_task(merged, moment, validate_date=False)
                if any(task.get(key) != edited[key] for key in schedule_fields):
                    _new_task(merged, moment)
                    task.update(schedule_at=moment.isoformat(), last_run_day=None, last_run_slot=None)
                    task.pop("last_scheduled_run_id", None)
                    if task["status"] != "PAUSED":
                        task.update(status="ACTIVE", missed_day=None, missed_time=None)
                task.update({key: edited[key] for key in fields})
                task.update({key: edited[key] for key in ("execution_tier", "max_amount_per_stock",
                                                          "max_position_pct", "cooldown_seconds")})
                task["read_only"] = tier_of_task(task) == "research_only"
            elif action == "dismiss_missed":
                slot = _missed_slot(task)
                task.update(status="PAUSED" if task["schedule_kind"] == "once" else "ACTIVE",
                            last_run_slot=slot.isoformat(), last_run_day=slot.date().isoformat(),
                            missed_day=None, missed_time=None)
            else:
                _set_task_paused(team_store, state, task, moment, paused=action == "pause")
            task["updated_at"] = moment.isoformat()
            if action in {"update", "dismiss_missed"}:
                task["control_version"] = task.get("control_version", 0) + 1
            if action == "delete":
                _cancel_task_cooldowns(team_store, state, task, moment)
        else:
            raise LocalSandboxError("SANDBOX_TASK_ACTION_INVALID", "不支持此定时任务操作。")
        _save(team_store, state)
        bindings = _bound_task_symbols(team_store, state, task, sandbox_store)
    if action in {"create", "update", "pause", "resume"} and task.get("task_id"):
        team_store.update_shared_context({
            "last_task_id": task["task_id"],
            "last_task_at": _local_time(None).isoformat(),
            "last_entity_type": "task",
        })
    card = scheduled_task_card(team_store, task, moment, action=action, before=before, bindings=bindings)
    next_run_at = card["next_run_at"]
    summary = card["summary"]
    if action == "resume" and task["status"] != "ACTIVE":
        summary = f"{task['task_id']} · {task['name']} · {_task_resume_label(task)}。"
        card.update(status=_task_resume_label(task), summary=summary)
    if action == "create":
        fallback_at = _fallback_check_at(task, next_run_at)
        if _advisor_brief(task):
            health = _channel_health(weixin_channel)
            sections = _brief_preview(bindings)
            lines = ["① 已完成的配置", *(f"{section['title']}：{section['summary']}" for section in sections)]
            if next_run_at:
                slot = datetime.fromisoformat(next_run_at)
                weekday = "一二三四五六日"[slot.weekday()]
                lines.append(f"下次运行：{slot:%Y-%m-%d} (周{weekday}) {slot:%H:%M} 北京时间，配置已核对无误。")
            lines.append("② 备用发送路径")
            if fallback_at:
                check = datetime.fromisoformat(fallback_at)
                lines.append(f"将在 {check:%Y-%m-%d %H:%M}（+15 分钟）再次核查：若主推送未确认签收，"
                             "将通过已就绪的直连向本微信对话按幂等键补发未签收的内容，并同步留痕至桌面任务记录。")
            else:
                lines.append("当前任务暂无可用的微信备用检查时间。")
            ready = ("微信通道状态暂不可读取，仅桌面留痕" if health.get("error") else
                     "主推送与备用补发已绑定直连" if health["weixin_ready"] else
                     "微信已绑定但通知未就绪，仅桌面留痕" if health["weixin_bound"] else "微信未绑定，仅桌面留痕")
            lines.extend(("③ 通道状态说明", f"{ready}。未配置独立 Webhook，微信推送依赖直连，并保留 15 分钟备用检查。"))
            summary += "\n" + "\n".join(lines)
        elif fallback_at:
            check = datetime.fromisoformat(fallback_at)
            summary += f"\n备用补发预计检查时间 {check:%Y-%m-%d %H:%M}（上海时间），微信主推送未签收时补发至桌面任务记录。"
        if fallback_at:
            result["fallback_check_at"] = fallback_at
        if task["notify_weixin"] and not _advisor_brief(task) and not _channel_health(weixin_channel)["weixin_bound"]:
            summary += "\n若要在微信接收，请先在桌面设置中绑定个人微信。"
    return {**result, "task": task, "next_run_at": next_run_at, "task_card": card, "summary": summary}


def _find_task(tasks, task_id, *, required=False):
    task = next((row for row in tasks if row["task_id"] == task_id), None)
    if required and task is None:
        raise LocalSandboxError("SANDBOX_TASK_NOT_FOUND", "未找到此定时任务，请核对任务编号。")
    return task



def _missed_slot(task):
    if task["status"] != "MISSED":
        raise LocalSandboxError("SANDBOX_TASK_NOT_MISSED", "此任务没有待处理的漏跑。")
    return _slot(date.fromisoformat(task["missed_day"]), task["missed_time"])


def _run_record(task, moment, slot, status, *, origin_channel="background", origin_mode="scheduled"):
    return {"run_id": secrets.token_hex(8).upper(), "task_id": task["task_id"],
            "task_name": task["name"], "day": slot.date().isoformat(),
            "scheduled_at": slot.isoformat(), "executed_at": moment.isoformat(),
            "status": status, "summary": "", "error_code": None,
            "elapsed_ms": 0, "model": None, "usage": {}, "tool_trace": [],
            "market_freshness": assess_market_freshness(source=None, observed_at=None, now=moment),
            "market_freshness_provided": False,
            "origin_channel": str(origin_channel or "background"),
            "origin_mode": str(origin_mode or "scheduled"),
            "notify_desktop": task.get("notify_desktop", True), "notify_weixin": task["notify_weixin"],
            **({"weixin_binding_key": task["weixin_binding_key"], "weixin_ready": task["weixin_ready"]}
               if task.get("weixin_binding_key") else {})}


def _record_missed_task(state, task, moment, slot):
    run = _run_record(task, moment, slot, "MISSED", origin_mode="missed")
    run.update(error_code="SANDBOX_TASK_MISSED",
               summary=f"错过计划运行时间 {slot:%Y-%m-%d %H:%M}（上海时间）。")
    task.update(status="MISSED", missed_day=run["day"], missed_time=slot.strftime("%H:%M"),
                last_status="MISSED", last_summary=run["summary"], updated_at=run["executed_at"])
    state["scheduled_task_runs"].append(run)
    return run


def _interrupt_run(run):
    run.update(status="INTERRUPTED", error_code="SANDBOX_TASK_INTERRUPTED",
               summary="上次调度中断，请手动试跑。")


def _claim_run(team_store, task_id, moment, mode, *, origin_channel="background"):
    with team_store._lock:
        state = team_store._load_unlocked()
        automatic_recovery = mode == "startup_catch_up"
        manual = mode in {"run_now", "catch_up"}
        trial = mode == "run_now"
        task = _find_task(state["scheduled_tasks"], task_id, required=manual)
        if task is None:
            return None
        running = [row for row in state["scheduled_task_runs"] if row["task_id"] == task_id
                   and (row.get("origin_mode") == "run_now") == trial and (
                       row["status"] == "RUNNING" or (trial and "task_control_version" in row and
                           row["status"] == "COMPLETED" and not row.get("tier_outcome"))
                   )]
        if (_busy(task, moment) if not trial else any(
            moment - datetime.fromisoformat(row["executed_at"]) < _RUN_LEASE for row in running
        )):
            if manual:
                raise LocalSandboxError("SANDBOX_TASK_ALREADY_RUNNING", "这个定时任务正在运行，请稍后查看结果。")
            return None
        if automatic_recovery:
            today = moment.date().isoformat()
            if (task["status"] != "MISSED" or classify_missed_policy(task) != "safe_auto_catch_up"
                    or task.get("last_auto_catch_up_day") == today):
                return None
            slot = _missed_slot(task)
            if _handled(task, slot):
                return None
            # Reserve the missed slot before invoking the runner, including across crashes.
            task.update(last_auto_catch_up_day=today, last_run_slot=slot.isoformat())
        elif mode == "catch_up":
            slot = _missed_slot(task)
        elif mode == "run_now":
            slot = moment
        else:
            slot, missed = _candidate(task, moment, team_store.profile_root)
            if missed:
                _record_missed_task(state, task, moment, missed)
                state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"])
                _save(team_store, state)
            if slot is None:
                return None
        run = _run_record(task, moment, slot, "RUNNING", origin_channel=origin_channel, origin_mode=mode)
        run.update(run_owner=_RUN_OWNER, task_control_version=task.get("control_version", 0))
        for prior in running:
            _interrupt_run(prior)
        if not trial:
            task.update(last_run_at=run["executed_at"], last_status="RUNNING", last_summary="",
                        last_scheduled_run_id=run["run_id"], updated_at=run["executed_at"])
        state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"] + [run])
        _save(team_store, state)
        agent_task = {**task, "read_only": tier_of_task(task) == "research_only"}
        if _advisor_brief(task) or task.get("target_scope") in {"watchlist", "holdings", "explicit"}:
            bindings = _bound_task_symbols(team_store, state, task)
            agent_task.update(bound_symbols=bindings, symbols=[row["symbol"] for row in bindings])
        return agent_task, run


def _safe_text(value, limit):
    return value[:limit] if isinstance(value, str) and not contains_sensitive_home_text(value) else None


def _attempt(run_agent, task):
    scope = task.get("target_scope")
    token = scheduled_research_targets.set(tuple(task.get("symbols") or ())
                                           if scope in {"watchlist", "holdings", "explicit"} else None)
    try:
        with chat_projection():
            result = run_agent(dict(task))
        return result if isinstance(result, Mapping) else {"ok": False, "error_code": "SANDBOX_TASK_RUN_FAILED"}
    except TimeoutError:
        return {"ok": False, "error_code": "SANDBOX_TASK_TIMEOUT"}
    except Exception as exc:
        code = getattr(exc, "code", None) or getattr(exc, "status_code", None)
        return {"ok": False, "error_code": str(code) if code else "SANDBOX_TASK_RUN_FAILED"}
    finally:
        scheduled_research_targets.reset(token)


def _transient(code):
    return bool(re.search(r"(?<!\d)429(?!\d)|RATE_LIMIT|TOO_MANY_REQUESTS|TIMEOUT|TIMED_OUT", code or "", re.I))


def _run_task(team_store, task_id, run_agent, moment, *, mode="scheduled", stop=None, origin_channel="background"):
    if stop and stop():
        return None
    claimed = _claim_run(team_store, task_id, moment, mode, origin_channel=origin_channel)
    if claimed is None:
        return None
    task, run = claimed
    agent_task = {**task, "role_key": resolve_task_role_key(task), "run_id": run["run_id"]}
    reminder = None
    if tier_of_task(task) == "research_only" and not re.search(r"分析|研判|研究|复盘|盯盘|筛选", task["goal"]):
        reminder = re.match(r"(?:请)?提醒我\s*(.+)", _NO_WEIXIN.sub("", task["goal"]).rstrip(" ，,。"))
    scoped = reminder is None and task.get("target_scope") in {"watchlist", "holdings", "explicit"}
    targets = list(task.get("symbols") or ()) if scoped else []
    if scoped:
        agent_task["bound_symbols"] = task["bound_symbols"][:MAX_SCHEDULED_SYMBOLS]
    advisor_brief = _advisor_brief(task)
    if advisor_brief:
        agent_task["goal"] += (
            f"\n请分别以「{ADVISOR_HEADINGS[0]}」和「{ADVISOR_HEADINGS[1]}」作为标题。"
            "第一段列行情来源、时间和最多三只核验过的短线候选，标明买入区间、止损、止盈。"
            "第二段仅针对绑定标的给操作建议及点位，以结构化行情为准。缺失资料须明确注明。"
        )
    started = clock.monotonic()
    for attempt in range(3):
        if stop and stop():
            return None
        answer = {"summary": f"定时提醒 · {reminder[1]}"} if reminder else _attempt(run_agent, agent_task)
        code = _safe_text(str(answer.get("error_code") or answer.get("code") or ""), 96)
        if mode == "startup_catch_up" or attempt == 2 or not _transient(code or str(answer.get("status", ""))):
            break
        clock.sleep(2**attempt)
    if stop and stop():
        return None
    summary = _safe_text(str(answer.get("reply") or answer.get("summary") or "").strip(), 16000)
    succeeded = bool(summary) and not code and answer.get("ok", True) is not False and answer.get("status") not in {
        "FAILED", "ERROR", "CANCELLED", "TIMEOUT", "BLOCKED",
    }
    trace = answer.get("tool_trace")
    safe_trace = []
    if isinstance(trace, list):
        for row in trace[:48]:
            if isinstance(row, dict):
                safe_trace.append({
                    key: value[:180] if isinstance(value, str) else value
                    for key, value in row.items()
                    if key in ("step", "tool", "ok", "elapsed_ms", "summary", "source", "code", "error_code", "prefetched")
                    and type(value) in (int, bool, str) and not contains_sensitive_home_text(value)
                })
    usage = answer.get("usage")
    elapsed = clock.monotonic() - started
    completed = moment + timedelta(seconds=elapsed)
    if succeeded and advisor_brief:
        summary = format_advisor_brief(summary)
    if advisor_brief and answer.get("holding_radar"):
        run["holding_radar"] = answer["holding_radar"]
        summary += "\n\n量化事实\n" + "\n".join(format_research_market(row) for row in run["holding_radar"])
    if scoped:
        selected = targets[:MAX_SCHEDULED_SYMBOLS]
        verified = set(answer.get("prefetched_symbols", answer.get("verified_symbols")) or ())
        covered = [symbol for symbol in selected if symbol in verified]
        unverified = [symbol for symbol in selected if symbol not in verified]
        overflow = targets[MAX_SCHEDULED_SYMBOLS:]
        run.update(target_scope=task["target_scope"], covered_symbols=covered,
                   unverified_symbols=unverified, overflow_symbols=overflow)
        summary = (summary or "定时研判未生成结果，请检查模型与数据来源。") + "\n行情已核验：" + ("、".join(covered) or "无")
        if unverified:
            summary += "\n未能核验行情：" + "、".join(unverified)
        if overflow:
            summary += f"\n超出单次 {MAX_SCHEDULED_SYMBOLS} 只上限，本轮未覆盖：" + "、".join(overflow)
    channel = answer.get("weixin_channel")
    if run["notify_weixin"] and channel:
        original = run.get("weixin_binding_key", channel.get("binding_key"))
        run.update(weixin_binding_key=original, weixin_ready=bool(
            channel.get("ready") and original == channel.get("binding_key")
        ))
    market_freshness = _result_market_freshness(answer, completed)
    raw_prices = answer.get("verified_prices")
    safe_prices = {}
    if isinstance(raw_prices, Mapping):
        for sym, pval in list(raw_prices.items())[:MAX_SCHEDULED_SYMBOLS]:
            if isinstance(sym, str) and sym.strip():
                pstr = _extract_quote_price(pval if isinstance(pval, Mapping) else {"last_price": pval})
                if pstr:
                    safe_prices[sym.strip().upper()] = pstr
    price_evidence = answer.get("price_evidence")
    market_freshness_provided = market_freshness is not None
    if isinstance(price_evidence, Mapping) and price_evidence and all(
        symbol in safe_prices and isinstance(row, Mapping) and row.keys() == {"source", "observed_at"}
        and row["observed_at"] is None for symbol, row in price_evidence.items()
    ):
        # Untimed legacy prices are still shown as UNKNOWN on the run receipt.
        market_freshness_provided = _result_market_freshness(
            {key: value for key, value in answer.items() if key != "price_evidence"}, completed,
        ) is not None
    raw_candidates = answer.get("screening_candidates")
    safe_candidates = None
    if isinstance(raw_candidates, list):
        safe_candidates = []
        for item in raw_candidates[:5]:
            if isinstance(item, Mapping) and isinstance(item.get("symbol"), str):
                act = str(item.get("action") or "WATCH").strip().upper()
                if act in {"BUY", "WATCH", "AVOID"}:
                    safe_candidates.append({
                        "symbol": item["symbol"].strip().upper(),
                        "action": act,
                        "reason": _safe_text(str(item.get("reason") or ""), 240) or "",
                    })
    run.update(status="COMPLETED" if succeeded else "FAILED",
               summary=summary or "定时研判未生成结果，请检查模型与数据来源。",
               error_code=None if succeeded else (code or "SANDBOX_TASK_RUN_FAILED"),
               elapsed_ms=round(elapsed * 1000), completed_at=completed.isoformat(),
               model=_safe_text(answer.get("model"), 128), tool_trace=safe_trace,
               verified_symbols=[s for s in (answer.get("verified_symbols") or ()) if isinstance(s, str)][:MAX_SCHEDULED_SYMBOLS],
               verified_prices=safe_prices,
               market_freshness=(market_freshness if market_freshness is not None else run["market_freshness"]),
               market_freshness_provided=market_freshness_provided,
               screening_candidates=safe_candidates,
               usage={key: value for key, value in usage.items()
                      if key in {"prompt_tokens", "completion_tokens", "total_tokens", "input_tokens", "output_tokens"}
                      and type(value) is int and value >= 0} if isinstance(usage, Mapping) else {})
    if mode in {"run_now", "catch_up"} and origin_channel == "weixin":
        run.update(delivery_status="PENDING", delivery_mode="SYNC_REPLY", fallback_check_at=None,
                   delivery_ready=not succeeded, notify_weixin=False)
    elif run["notify_weixin"]:
        run.update(delivery_status="PENDING", delivery_ready=not succeeded,
                   advisor_brief=bool(succeeded and advisor_brief),
                   fallback_check_at=((datetime.fromisoformat(run["scheduled_at"]) + FALLBACK_DELAY).isoformat()
                                      if mode not in {"run_now", "catch_up"} else None))
    with team_store._lock:
        state = team_store._load_unlocked()
        task = _find_task(state["scheduled_tasks"], task_id)
        runs = state["scheduled_task_runs"]
        previous = next((row for row in runs if row["run_id"] == run["run_id"]), None)
        if previous is not None and previous["status"] != "RUNNING":
            return task, previous
        if previous is not None:
            previous.update(run)
        else:
            state["scheduled_task_runs"] = retain_task_runs(runs + [run])
        if task and mode != "run_now" and task.get("last_scheduled_run_id") == run["run_id"]:
            task.update(last_status=run["status"], last_summary=run["summary"])
            if task.get("control_version", 0) == run["task_control_version"]:
                task.update(last_run_day=run["day"], last_run_slot=run["scheduled_at"],
                            missed_day=None, missed_time=None)
                if task["schedule_kind"] == "once" and not _cooldown_parent_paused(task):
                    task["status"] = "PAUSED" if succeeded else "FAILED"
                    if succeeded:
                        task["paused_after_once"] = True
                elif task["status"] == "MISSED":
                    task["status"] = "ACTIVE"
        _save(team_store, state)
    if not succeeded:
        _arm_delivery_fallback(team_store, run, completed)
    return task, run


_SYMBOL_IN_SUMMARY = re.compile(r"(?<![0-9])([0-9]{6})[.\uff0e](SH|SZ|BJ)(?![A-Za-z0-9])", re.ASCII)


def _ran_symbols(run):
    """Symbols this run actually verified, in first-seen order, for follow-ups."""
    found = [str(sym).upper() for sym in (run.get("verified_symbols") or ()) if isinstance(sym, str) and sym.strip()]
    for text in (run.get("summary") or "",):
        found.extend(match[0].upper().replace("\uff0e", ".") for match in _SYMBOL_IN_SUMMARY.finditer(text))
    for row in run.get("tool_trace") or ():
        if isinstance(row, Mapping):
            found.extend(match[0].upper().replace("\uff0e", ".") for match in
                         _SYMBOL_IN_SUMMARY.finditer(str(row.get("summary") or "")))
    return list(dict.fromkeys(found))[:15]


def _build_decision_from_run(task, run):
    existing = task.get("run_decision")
    if (isinstance(existing, Mapping) and existing.get("action") in {"BUY", "SELL", "EXIT"}
            and normalize_ashare_code_or_symbol(existing.get("symbol"))):
        return existing
    for row in run.get("screening_candidates") or ():
        if row["action"] != "BUY":
            continue
        symbol = normalize_ashare_code_or_symbol(row["symbol"])
        if symbol:
            decision = {"symbol": symbol, "action": "BUY"}
            price = (run.get("verified_prices") or {}).get(symbol)
            if price:
                decision["suggested_price"] = price
            return decision
    return None


def _finalize_task_run(team_store, task, run, *, sandbox_store=None, quote_fetcher=None,
                       moment=None, mode="scheduled", origin_channel="background"):
    """Single post-processing pipeline shared by scheduled, run_now and catch_up runs."""
    if task is None or run is None or run.get("status") != "COMPLETED":
        return run
    started = clock.monotonic()
    detected = _local_time(moment)
    if run.get("completed_at"):
        detected = max(detected, datetime.fromisoformat(run["completed_at"]))
    symbols = _ran_symbols(run)
    if symbols:
        # Both desktop and Weixin follow-ups («把第 1 和第 3 只加自选») resolve against this list.
        from aq_next.ashare_symbol_resolver import AshareSymbolResolver
        resolver = AshareSymbolResolver(team_store.profile_root, allow_network=False)
        listed_channel = (
            origin_channel if origin_channel in {"weixin", "desktop"}
            else ("weixin" if task.get("notify_weixin") else "desktop")
        )
        team_store.record_listed_items(
            [{"symbol": symbol, "name": resolver.lookup_name(symbol) or symbol} for symbol in symbols],
            channel=listed_channel,
            task_id=task["task_id"],
        )
    effective_task = dict(task)
    if run.get("market_freshness_provided"):
        effective_task["market_freshness"] = run["market_freshness"]
    tier = tier_of_task(effective_task)
    prefer_quote_price = False
    if tier != "research_only" and sandbox_store is not None:
        decision = _build_decision_from_run(effective_task, run)
        if decision is not None:
            prefer_quote_price = decision is not effective_task.get("run_decision")
            effective_task["run_decision"] = decision
        if mode == "run_now" and tier == "notify_then_auto_immediate":
            # Manual rehearsal of a Tier-4 task automatically steps down to a cooldown
            # window so a test run never fires an irreversible immediate order by mistake.
            effective_task["execution_tier"] = "notify_then_auto_cooldown"
            run["summary"] += "\n手动试跑已自动降级为冷静期保护。"
    outcome = execute_task_tier(
        team_store, effective_task, run_summary=run.get("summary") or "",
        sandbox_store=sandbox_store, quote_fetcher=quote_fetcher, now=detected,
        origin_channel=origin_channel, origin_mode=mode, prefer_quote_price=prefer_quote_price,
        task_control_version=run["task_control_version"], run_id=run["run_id"],
    )
    if outcome.get("status") == "DEGRADED" and outcome.get("degraded_reason"):
        outcome["summary"] = (
            (outcome.get("summary") or run.get("summary") or "")
            + f"\n\n风控降级（仅研判推送，未下模拟单）：{outcome['degraded_reason']}。"
        )
    run["tier_outcome"] = outcome
    if run.get("delivery_status") == "PENDING":
        run["delivery_ready"] = True
    if outcome.get("summary") and outcome["summary"] != run.get("summary"):
        run["summary"] = outcome["summary"]
    with team_store._lock:
        state = team_store._load_unlocked()
        stored_run = run
        for row in state["scheduled_task_runs"]:
            if row["run_id"] == run["run_id"]:
                stored_run = row
                if row["status"] == "INTERRUPTED":
                    return row
                row.update(tier_outcome=outcome, summary=run.get("summary"))
                if run.get("delivery_status") == "PENDING":
                    row["delivery_ready"] = True
                break
        stored_task = _find_task(state["scheduled_tasks"], task["task_id"])
        if (stored_task and mode != "run_now" and stored_task.get("last_scheduled_run_id") == run["run_id"]
                and stored_task.get("control_version", 0) == run["task_control_version"]):
            stored_task["last_summary"] = stored_run.get("fallback_summary") or run.get("summary") or ""
        state["version"] = int(state.get("version", 1)) + 1
        team_store._save_unlocked(state)
    _arm_delivery_fallback(team_store, run, detected + timedelta(seconds=clock.monotonic() - started))
    return run


def run_due_scheduled_tasks(team_store, *, run_agent, now: datetime | None = None, stop=None,
                            sandbox_store=None, quote_fetcher=None) -> list[dict[str, Any]]:
    detected = _local_time(now)
    with team_store._lock:
        tasks = team_store._load_unlocked()["scheduled_tasks"]
    due = [task["task_id"] for task in tasks if should_poll_scheduled_task(task, detected, team_store.profile_root)]
    if not due:
        return []
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="sandbox-scheduled") as pool:
        futures = [pool.submit(copy_context().run, _run_task, team_store, task_id, run_agent, detected, stop=stop,
                               origin_channel="background")
                   for task_id in due]
        finished = [result for future in futures if (result := future.result())]
    results = []
    for task, run in finished:
        if task is None or run is None:
            continue
        run = _finalize_task_run(
            team_store, task, run, sandbox_store=sandbox_store, quote_fetcher=quote_fetcher,
            moment=detected, mode="scheduled", origin_channel="background",
        )
        results.append(run)
    return results


def recover_missed_tasks_on_startup(team_store, *, run_agent, now=None, notify=None) -> dict[str, Any]:
    """Recover expired slots and emit new interruption or missed receipts to notify(run)."""
    moment = _local_time(now)
    resume_scheduled_delivery_fallbacks(team_store, now=moment)
    result = {"interrupted": [], "marked_missed": [], "auto_caught_up": []}
    notices, catch_up = [], []
    with team_store._lock:
        state = team_store._load_unlocked()
        tasks = {task["task_id"]: task for task in state["scheduled_tasks"]}
        for run in state["scheduled_task_runs"]:
            trial = run.get("origin_mode") == "run_now"
            manual_finalizing = (trial and ("task_control_version" in run or run.get("task_revision")) and run["status"] == "COMPLETED"
                                 and not run.get("tier_outcome"))
            if (run["status"] != "RUNNING" and not manual_finalizing) or (run.get("run_owner") == _RUN_OWNER
                    and moment < datetime.fromisoformat(run["executed_at"]) + _RUN_LEASE):
                continue
            _interrupt_run(run)
            task = tasks.get(run["task_id"])
            if not trial and task and task["last_status"] == "RUNNING" and task["last_run_at"] == run["executed_at"]:
                task.update(last_status=run["status"], last_summary=run["summary"], updated_at=moment.isoformat())
                if run.get("origin_mode") == "startup_catch_up" and task["status"] == "MISSED":
                    task.update(status="FAILED" if task["schedule_kind"] == "once" else "ACTIVE",
                                last_run_day=run["day"], missed_day=None, missed_time=None)
            result["interrupted"].append(run["run_id"])
            notices.append(run)

        for task_id, task in tasks.items():
            _, missed = _candidate(task, moment, team_store.profile_root, look_back=True)
            receipt = _record_missed_task(state, task, moment, missed) if missed else None
            if task["status"] != "MISSED":
                continue
            if classify_missed_policy(task) == "safe_auto_catch_up":
                catch_up.append(task_id)
            else:
                result["marked_missed"].append(task_id)
            if receipt is not None:
                notices.append(receipt)
        if notices:
            state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"])
            _save(team_store, state)
    if notify is not None:
        for run in notices:
            notify(dict(run))
    for task_id in catch_up:
        claimed = _run_task(team_store, task_id, run_agent, moment, mode="startup_catch_up")
        if claimed is not None:
            task, run = claimed
            _finalize_task_run(team_store, task, run, moment=moment, mode="startup_catch_up")
            if run["status"] == "COMPLETED":
                result["auto_caught_up"].append(task_id)
    return result


def unified_schedule_overview(team_store, *, paper_schedule=None, now=None) -> dict[str, Any]:
    """Project sandbox tasks and optional PaperScheduler.status() snapshots for display."""
    moment = _local_time(now)
    schedules = [
        {"source": "sandbox", "id": task["task_id"], "name": task["name"],
         "role_key": resolve_task_role_key(task), "missed_policy": classify_missed_policy(task),
         "next_run_at": _next_run_at(task, moment, team_store.profile_root), "status": task["status"]}
        for task in team_store.status()["scheduled_tasks"]
    ]
    if paper_schedule is not None:
        snapshots = [paper_schedule] if isinstance(paper_schedule, Mapping) else paper_schedule
        schedules.extend(
            {"source": "paper", "id": plan.get("schedule_id") or plan.get("task_key"),
             "name": plan.get("name") or plan.get("schedule_id"),
             "role_key": plan.get("role_key") or "researcher", "missed_policy": "mark_missed_only",
             "next_run_at": plan.get("next_run_at"),
             "status": plan.get("plan_state") or plan.get("status") or "UNKNOWN"}
            for plan in snapshots
        )
    return {"as_of": moment.isoformat(), "schedules": schedules}


def _cooldown_parent_paused(task):
    return task["status"] == "PAUSED" and not (
        task["schedule_kind"] == "once" and task.get("paused_after_once")
    )


def _pending_cooldown(state, cooldown_id):
    row = next((item for item in state.get("scheduled_cooldowns") or ()
                if item["cooldown_id"] == cooldown_id and item["status"] == "PENDING"), None)
    if row is None:
        return None, None
    task = _find_task(state["scheduled_tasks"], row["task_id"])
    if task is None and not row.get("standalone"):
        return None, None
    if task and _cooldown_parent_paused(task):
        return None, None
    return row, task


def sweep_due_cooldowns(team_store, sandbox_store, *, now=None, quote_fetcher=None) -> list[dict[str, Any]]:
    """Submit every cooldown whose window elapsed; cancellation already won."""
    from aq_next.local_sandbox_paper import estimate_ashare_fees

    moment = _local_time(now)
    submitted = []
    for row in due_cooldowns(team_store, now=moment):
        cooldown_id = row["cooldown_id"]
        with team_store._lock:
            pending, _ = _pending_cooldown(team_store._load_unlocked(), cooldown_id)
            if pending is None:
                continue
        order = row["order"]
        quote_error = None
        quote = None
        try:
            if quote_fetcher is not None:
                quote = quote_fetcher(order["symbol"])

        except Exception as exc:
            quote = {"freshness_status": "UNKNOWN"}
            quote_error = _safe_text(str(exc), 180) or type(exc).__name__
        with team_store._lock, sandbox_store._lock:
            state = team_store._load_unlocked()
            pending, task = _pending_cooldown(state, cooldown_id)
            if pending is None:
                continue
            order = pending["order"]
            payload = _cooldown_order_payload(pending)
            status, detail = "EXECUTED", ""
            try:
                receipt = team_store._scheduled_auto_order_receipt_unlocked(
                    state, sandbox_store, payload["command_key"], payload,
                )
            except LocalSandboxError as exc:
                if exc.code != "SANDBOX_ORDER_COMMAND_CONFLICT":
                    raise
                status, detail = "FAILED", str(exc)
                quantity = 0
            else:
                quantity = receipt["order"]["quantity"] if receipt is not None else None
            if quantity is None:
                sandbox_state = sandbox_store.status()
                autopilot = state["autopilot"]
                side = order.get("side", "BUY")
                held = next((item for item in sandbox_state.get("positions") or ()
                             if item.get("symbol") == order.get("symbol")), None)
                # The preview's observation is historical evidence. The current quote gates settlement.
                blocked = tier_risk_gate(tier="notify_then_auto_cooldown", task=task or {},
                                         sandbox=sandbox_state, autopilot=autopilot,
                                         sandbox_state=sandbox_state, team_state=state, now_dt=moment,
                                         quote=quote, side=side)
                if blocked and quote_error:
                    blocked.append(quote_error)
                quantity, reasons = (0, blocked) if blocked else compute_tier_quantity(
                    side=side, symbol=order["symbol"], price=order.get("limit_price"), sandbox=sandbox_state,
                    task=task or {}, autopilot=autopilot, held=held, now=moment, requested=order["quantity"],
                    pending_orders=(sandbox_store._load_unlocked() or {}).get("orders", ()),
                    estimate_fees=partial(estimate_ashare_fees, symbol=order["symbol"], target_date=moment.date().isoformat()),
                )
                if quantity <= 0:
                    status, detail = "DEGRADED", degradation_reason(reasons)
                else:
                    try:
                        team_store.submit_auto_order_if_allowed(
                            sandbox_store, {**payload, "quantity": quantity},
                            symbol=order["symbol"], trigger="SCHEDULED_TASK", explicit_auto=True, now_dt=moment,
                        )
                    except LocalSandboxError as exc:
                        status, detail = "FAILED", str(exc)
            state = team_store._load_unlocked()
            pending, _ = _pending_cooldown(state, cooldown_id)
            if pending is None:
                continue
            pending.update(status=status, settled_at=moment.isoformat(),
                           settled_quantity=quantity, settled_detail=detail)
            state["version"] = int(state.get("version", 1)) + 1
            team_store._save_unlocked(state)
        submitted.append({"cooldown_id": cooldown_id, "status": status,
                          "quantity": quantity, "detail": detail,
                          "summary": (f"\u51b7\u9759\u671f\u5230\u671f\uff1a{order.get('symbol')} "
                                      f"{quantity} \u80a1\u5df2\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\u3002"
                                      if status == "EXECUTED" else
                                      f"\u51b7\u9759\u671f\u5230\u671f\u4f46\u672a\u4e0b\u5355\uff1a{detail}")})
    return submitted
