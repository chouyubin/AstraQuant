"""Read-only recurring research tasks for the local A-share sandbox."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import re
import secrets
import time as clock
from typing import Any, Mapping
from zoneinfo import ZoneInfo

from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError, chat_projection
from aq_next.sandbox_calendar import next_trading_day, trading_day


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DUE_WINDOW = timedelta(minutes=15)
_RUN_LEASE = timedelta(seconds=285)
MAX_TASKS = 20
MAX_TASK_RUNS = MAX_TASKS * 10
_WEEKLY = re.compile(r"每(?:周|星期)([一二三四五六日天])\s*")
_INTERVAL = re.compile(r"(?:盘中|交易时段(?:内)?)?\s*每隔?([0-9]{1,3}|[一二三四五六七八九十]{1,3})分钟\s*")
_TASK_ID = re.compile(r"TASK-[0-9A-F]{8}", re.I | re.ASCII)
_CLOCK = re.compile(
    r"(?P<part>凌晨|早上|早盘|上午|中午|下午|午后|晚上|傍晚)?\s*"
    r"(?:(?P<clock>[0-9]{1,2}[:：][0-9]{2})(?![0-9])|"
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
_CONTROL = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:(?:把\s*)?(?:(?:定时|自动化)?任务\s*)?(TASK-[0-9A-F]{8})\s*"
    r"(暂停|恢复|继续|删除|立即运行|马上试跑|试跑)|"
    r"(暂停|恢复|继续|删除|立即运行|马上试跑|试跑)\s*(?:(?:定时|自动化)?任务\s*)?(TASK-[0-9A-F]{8}))[。！？!！\s]*$",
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
    r"周末也要|仅一次|只运行一次|只执行一次|执行一次|一次性|仅今天|仅明天|今天|明天|"
    r"\d{4}-\d{2}-\d{2}|的|在|于|盘前|盘后|早盘|午盘|尾盘|开盘|收盘)[，,\s]*)*"
)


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


def parse_scheduled_task_command(text: str, *, now: datetime | None = None) -> dict[str, Any] | None:
    text = text.strip()
    control = _CONTROL.fullmatch(text)
    if control:
        verb = control[2] or control[3]
        tid = (control[1] or control[4]).upper()
        action = {"暂停": "pause", "恢复": "resume", "继续": "resume", "删除": "delete",
                  "立即运行": "run_now", "马上试跑": "run_now", "试跑": "run_now"}[verb]
        return {"action": action, "task_id": tid}
    if _LIST.fullmatch(text):
        return {"action": "list"}
    create = _CREATE.match(text)
    if _UNCERTAIN_CREATE.search(text) or _QUESTION_CREATE.search(text):
        return None
    task_text = (text[create.end():].lstrip(" ：:，,。")
                 if create else re.sub(
                     r"^(?:(?:请|帮我|给我|替我|帮忙|麻烦|再|另外|还|也|顺便)\s*)*"
                     r"(?:(?:做|建|新建|创建|加|添加|设|设置|安排|定|弄)(?:一个|个|一条)?\s*)?",
                     "", text,
                 ))
    weekly = _WEEKLY.match(task_text)
    interval = _INTERVAL.match(task_text)
    prefix = weekly or interval or _SCHEDULE_PREFIX.match(task_text)
    clock = None if interval else _CLOCK.match(task_text, prefix.end())
    recurring = weekly or re.match(r"每天|每日|每个?(?:A股)?交易日|每个?工作日|每个自然日|(?:仅)?明天", task_text)
    if not create and not (interval or (clock and recurring)):
        return None
    schedule = task_text[:clock.end()] if clock else task_text[:prefix.end()]
    explicit_date = re.search(r"\b\d{4}-\d{2}-\d{2}\b", schedule, re.ASCII)
    run_date = explicit_date[0] if explicit_date else None
    if not run_date and ("明天" in schedule or "今天" in schedule):
        run_date = (_local_time(now).date() + timedelta(days=int("明天" in schedule))).isoformat()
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
              "run_time": _parse_clock(clock) if clock else "", "run_date": run_date,
              "notify_weixin": bool(_NOTIFY.search(task_text))}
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


def parse_cooldown_edit(text: str) -> int | None:
    """Parse standalone chat requests like '把冷静期改成3分钟' or '冷静期调到90秒'."""
    body = str(text or "").strip()
    if not body or "冷静期" not in body or _UNCERTAIN_CREATE.search(body) or _QUESTION_CREATE.search(body):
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
    r"(暂停|恢复|继续|删除|删掉)(?:\s*(?:它|这个|刚才那个|刚才那条|一下|吧))*)[。！!]*$"
)
_BARE_CTX_TIME = re.compile(
    r"^(?:(?:请|帮我|给我|麻烦)\s*)*(?:把\s*)?(?:它|这个|刚才那个|刚才那条|上一[个条]|时间)?\s*"
    r"(?:改(?:成|到|为)|调(?:整)?(?:到|成|为))\s*(.+?)[。！!]*$"
)


def parse_bare_task_control(text: str) -> dict[str, Any] | None:
    """Recognize short contextual task controls without requiring TASK-XXXX or the word '任务'."""
    body = str(text or "").strip()
    if not body or len(body) > 64 or _UNCERTAIN_CREATE.search(body) or _QUESTION_CREATE.search(body):
        return None
    if re.search(r"提醒|预警|自选|持仓|挂单|委托|沙盒|盯盘|冷静期", body):
        return None
    if _BARE_RUN.fullmatch(body):
        return {"action": "run_now", "strong": True}
    ctrl = _BARE_CTX_CTRL.fullmatch(body)
    if ctrl:
        has_pronoun = bool(ctrl[1]) or bool(re.search(r"它|这个|刚才|上一", body))
        verb = ctrl[2]
        action = {"暂停": "pause", "恢复": "resume", "继续": "resume", "删除": "delete", "删掉": "delete"}[verb]
        return {"action": action, "strong": False, "has_pronoun": has_pronoun}
    edit = _BARE_CTX_TIME.fullmatch(body)
    if edit:
        clk = _CLOCK.search(edit[1])
        parsed_t = _parse_clock(clk) if clk else ""
        if parsed_t:
            return {"action": "update", "run_time": parsed_t, "strong": False, "has_pronoun": True}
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
    return timedelta(0) <= (moment - dt) <= timedelta(seconds=ttl_seconds) or (moment - dt) < timedelta(seconds=ttl_seconds)


def resolve_task_target(team_store, text: str, *, prefer_recent: bool = False,
                        recent_ttl_seconds: int = 1800, now: datetime | None = None) -> dict[str, Any] | None:
    """Match a task by TASK-ID, '刚才那个任务' (last_task_id), name/time keyword, or recent focus."""
    body = str(text or "").strip()
    tasks = list(team_store.status().get("scheduled_tasks") or [])
    if not tasks:
        return None
    tid = _TASK_ID.search(body)
    if tid:
        return _find_task(tasks, tid[0].upper())
    shared = team_store.get_shared_context()
    last_id = shared.get("last_task_id")
    if re.search(r"刚才(?:那个|那条|建的)?|刚刚(?:那个|那条|建的)?|上一[个条]|最新(?:那个|那条)?|它|这个", body):
        if last_id:
            found = _find_task(tasks, str(last_id).upper())
            if found:
                return found
        return tasks[-1]
    scored = []
    for row in tasks:
        name = str(row.get("name") or "")
        goal = str(row.get("goal") or "")
        rt = str(row.get("run_time") or "")
        hits = 0
        if rt and rt in body:
            hits += 2
        if "早盘" in body and ("早盘" in name or "早盘" in goal or rt.startswith("09:")):
            hits += 2
        if "尾盘" in body and ("尾盘" in name or "尾盘" in goal or rt.startswith("14:")):
            hits += 2
        if "复盘" in body and ("复盘" in name or "复盘" in goal):
            hits += 2
        if "短线" in body and ("短线" in name or "短线" in goal):
            hits += 2
        if name and len(name) >= 2 and name[:4] in body:
            hits += 3
        if hits:
            scored.append((hits, row))
    if len(scored) == 1:
        return scored[0][1]
    if scored:
        scored.sort(key=lambda pair: pair[0], reverse=True)
        if len(scored) == 1 or scored[0][0] > scored[1][0]:
            return scored[0][1]
    if prefer_recent and last_id:
        found = _find_task(tasks, str(last_id).upper())
        if found:
            moment = _local_time(now)
            last_at = shared.get("last_task_at") or shared.get("updated_at")
            if len(tasks) == 1 or not last_at or _is_recent_iso(last_at, moment, recent_ttl_seconds):
                return found
    return tasks[-1] if len(tasks) == 1 else None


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
                 origin_channel="background", origin_mode="scheduled"):
    """Persist one 「预告后等冷静期」 order until it is executed or cancelled."""
    with team_store._lock:
        state = team_store._load_unlocked()
        rows = state.setdefault("scheduled_cooldowns", [])
        cooldown_id = f"CLD-{secrets.token_hex(4).upper()}"
        rows.append({"cooldown_id": cooldown_id, "task_id": task_id, "status": "PENDING",
                     "order": dict(order), "summary": summary,
                     "origin_channel": str(origin_channel or "background"),
                     "origin_mode": str(origin_mode or "scheduled"),
                     "created_at": _local_time(None).isoformat(),
                     "expires_at": expires_at.isoformat()})
        state["scheduled_cooldowns"] = rows[-40:]
        state["version"] = int(state.get("version", 1)) + 1
        team_store._save_unlocked(state)
        return {"cooldown_id": cooldown_id, "task_id": task_id, "expires_at": expires_at.isoformat()}


def cancel_cooldown(team_store, cooldown_id=None, *, task_id=None):
    """Mark a pending cooldown CANCELLED so the sweep never submits it."""
    with team_store._lock:
        state = team_store._load_unlocked()
        rows = state.get("scheduled_cooldowns") or []
        target = next((row for row in rows
                       if row.get("status") == "PENDING"
                       and (row.get("cooldown_id") == cooldown_id
                            or (cooldown_id is None and task_id and row.get("task_id") == task_id))), None)
        if target is None:
            raise LocalSandboxError("SANDBOX_COOLDOWN_NOT_FOUND", "没有待执行的冷静期任务。")
        target["status"] = "CANCELLED"
        target["cancelled_at"] = _local_time(None).isoformat()
        state["version"] = int(state.get("version", 1)) + 1
        team_store._save_unlocked(state)
        return {"cooldown_id": target["cooldown_id"], "status": "CANCELLED",
                "summary": "已拦截冷静期任务，本次不会下任何模拟单。"}


def due_cooldowns(team_store, *, now=None):
    moment = _local_time(now)
    return [row for row in cooldown_state(team_store)
            if row.get("status") == "PENDING"
            and datetime.fromisoformat(row["expires_at"]) <= moment]


def _tier_caps_text(task):
    tier = tier_of_task(task)
    if tier == "research_only":
        return ""
    parts = []
    if task.get("max_amount_per_stock"):
        parts.append(f"单只最大金额 ¥{task['max_amount_per_stock']:,.0f}")
    if task.get("max_position_pct"):
        parts.append(f"持仓上限 {task['max_position_pct']:g}%")
    if tier == "notify_then_auto_cooldown":
        parts.append(f"冷静期 {int(task.get('cooldown_seconds') or DEFAULT_COOLDOWN_SECONDS)} 秒")
    return ("（" + " · ".join(parts) + "）") if parts else ""


def wizard_prompt(team_store, payload, *, duplicate=None):
    """One clear paragraph that asks for exactly what is still unknown."""
    autopilot = team_store.status()["autopilot"]
    when = payload.get("run_time") or "按计划"
    head = f"准备建立定时任务：{when} · {str(payload.get('goal') or payload.get('name') or '').strip()[:40]}。"
    if duplicate is not None:
        head = (f"已有同时间同目标的任务 {duplicate['task_id']}（{duplicate['name']}）。\n"
                "如果你要的就是它，直接回「保留现有」；否则回答下面的档位。\n")
    amount = autopilot.get("max_single_order_amount", 20000.0)
    position = autopilot.get("max_position_pct", 25.0)
    lines = [
        head,
        "请选执行档位：",
        "1 · 仅研判只读（不下单）",
        "2 · 推提案等你确认",
        f"3 · 推预告 + 冷静期自动下模拟单（默认冷静期 {DEFAULT_COOLDOWN_SECONDS // 60} 分钟，"
        "可随时说「冷静期改 3 分钟」修改，回「取消」可拦截）",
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
    if len(command.get("goal") or "") < 1:
        return None
    tier = normalize_execution_tier(command.get("execution_tier"))
    if tier == "research_only":
        # Tier 1 is read-only: it lands immediately and needs no second step.
        command["ask_tier"] = False
        team_store.update_shared_context({}, clear_wizard=True)
        if create_task is not None:
            return create_task(command)
        return manage_scheduled_tasks(team_store, command, run_agent=run_agent, now=now)
    # Trading tiers echo a summary and wait for 确认 (bare word works over Weixin).
    autopilot = team_store.status()["autopilot"]
    command.setdefault("max_amount_per_stock", autopilot.get("max_single_order_amount", 20000.0))
    command.setdefault("max_position_pct", autopilot.get("max_position_pct", 25.0))
    command.setdefault("cooldown_seconds", DEFAULT_COOLDOWN_SECONDS)
    team_store.update_shared_context({}, clear_wizard=True)
    return {"ok": True, "kind": "ACTION_CONFIRM", "action": "scheduled_task_confirm",
            "requires_explicit_confirmation": True, "command": command,
            "summary": (f"即将建立任务：{command.get('run_time') or '按计划'} · "
                        f"{str(command.get('goal') or '').strip()[:40]}\n"
                        f"{_tier_label(tier)}\n"
                        f"单只最大金额 ¥{float(command['max_amount_per_stock']):,.0f} · "
                        f"持仓上限 {float(command['max_position_pct']):g}%"
                        + (f" · 冷静期 {int(command['cooldown_seconds'])} 秒"
                           if tier == "notify_then_auto_cooldown" else "")
                        + "。回复「确认」即可正式落地。")}


def open_wizard(team_store, payload, *, duplicate=None):
    """Persist the question so the next message can answer it, even later."""
    command = {key: value for key, value in payload.items() if key not in {"ask_tier"}}
    team_store.update_shared_context({"pending_wizard": {
        "command": command, "duplicate": duplicate,
        "expires_at": (_local_time(None) + timedelta(minutes=15)).isoformat(),
    }})
    return wizard_prompt(team_store, payload, duplicate=duplicate)


def _extract_quote_price(quote, side="BUY") -> str | None:
    """Safely extract a positive numeric price string from either a Mapping or SandboxExecutionQuote."""
    if quote is None:
        return None
    raw = None
    if isinstance(quote, Mapping):
        for key in ("last_price", "price", "close", "last"):
            if quote.get(key) not in (None, ""):
                raw = quote.get(key)
                break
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
                     decision=None, team_state=None, now_dt=None):
    """Turn a tier into either a trade plan or a documented degradation."""
    tier = tier_of_task(task)
    decision = decision or {}
    side = "SELL" if decision.get("action") in {"SELL", "EXIT"} else "BUY"
    price = decision.get("suggested_price") or _extract_quote_price(quote, side=side)
    symbol = decision.get("symbol")
    blocked = tier_risk_gate(tier=tier, task=task, sandbox=sandbox, autopilot=autopilot,
                             sandbox_state=sandbox_state, team_state=team_state,
                             now_dt=now_dt or _local_time(None), quote=quote)
    if blocked:
        return {"status": "DEGRADED", "reasons": blocked, "symbol": symbol, "side": side}
    held = next((row for row in sandbox.get("positions") or () if row.get("symbol") == symbol), None)
    quantity, reasons = compute_tier_quantity(
        side=side, price=price, sandbox=sandbox, task=task, autopilot=autopilot,
        requested=decision.get("suggested_quantity"), held=held,
        pending_orders=sandbox.get("orders") or (), estimate_fees=estimate_fees,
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
    "RISK_INSUFFICIENT_BUDGET": "可用资金不足 100 股",
    "RISK_T1_LOCKED": "受 T+1 锁定，当前不可卖",
    "RISK_INSUFFICIENT_SELLABLE": "可卖数量为 0",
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


_WIZARD_AMOUNT = re.compile(
    r"(?:单只|每只|单票)?(?:最大)?(?:金额)?\s*"
    r"(?:上限|控制)?\s*(?:改成|设成|设为|是)?\s*"
    r"([0-9]+(?:\.[0-9]+)?)\s*(万|千|w|W)?(?=\s*(?:元|，|,|。|$|持仓|上限))"
)
_WIZARD_POSITION = re.compile(
    r"(?:持仓|仓位|上限)(?:上限)?\s*(?:改成|设成|设为|是|\s)*"
    r"([0-9]+(?:\.[0-9]+)?)\s*%"
)
_WIZARD_COOLDOWN_MIN = re.compile(
    r"冷静期\s*(?:改成|调成|设成|改为|调为|设为|改|是)?\s*"
    r"([0-9]+|[\u4e00\u4e8c\u4e09\u56db\u4e94\u516d\u4e03\u516b\u4e5d\u5341]{1,3})\s*分钟"
)
_WIZARD_COOLDOWN_SEC = re.compile(
    r"冷静期\s*(?:改成|调成|设成|设为)?\s*([0-9]{1,3})\s*秒"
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
        answer["execution_tier"] = EXECUTION_TIERS[int(body) - 1]
    amount = _WIZARD_AMOUNT.search(body)
    if amount:
        try:
            answer["max_amount_per_stock"] = _amount_of(amount[1], amount[2])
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
    max_amount = _tier_amount(payload.get("max_amount_per_stock"), "SANDBOX_TASK_AMOUNT_INVALID",
                              "单只最大金额需在 100 至 1000000 元之间。",
                              low=Decimal("100"), high=Decimal("10000000"))
    max_position_pct = _tier_amount(payload.get("max_position_pct"), "SANDBOX_TASK_POSITION_INVALID",
                                    "持仓上限需在 1% 至 100% 之间。",
                                    low=Decimal("1"), high=Decimal("100"))
    cooldown_seconds = _cooldown_seconds(payload.get("cooldown_seconds"))
    if tier != "research_only" and max_amount is None and max_position_pct is None:
        # A trading tier without its own caps inherits the global guardrails, so
        # the run never has to guess; the values stay explicit on the task.
        max_amount, max_position_pct = None, None
    stamp = moment.isoformat()
    return {"task_id": f"TASK-{secrets.token_hex(4).upper()}", "name": name.strip(), "goal": goal.strip(),
            "schedule_kind": kind, "run_time": run_time, "run_date": run_date, "notify_weixin": notify,
            "weekday": weekday if kind == "weekly" else None,
            "interval_minutes": interval if kind == "intraday_interval" else None,
            "notify_desktop": desktop, "schedule_at": stamp, "last_run_slot": None,
            "missed_day": None, "missed_time": None,
            "execution_tier": tier, "max_amount_per_stock": max_amount,
            "max_position_pct": max_position_pct, "cooldown_seconds": cooldown_seconds,
            "read_only": tier == "research_only", "status": "ACTIVE", "created_at": stamp, "updated_at": stamp,
            "last_run_day": None, "last_run_at": None, "last_status": None, "last_summary": ""}


def compute_tier_quantity(*, side, price, sandbox, task, autopilot, requested=None,
                          held=None, pending_orders=(), estimate_fees):
    """Decide how many 100-share lots a tier may actually trade.

    Returns ``(quantity, reasons)``. ``quantity`` is 0 whenever any guardrail
    refuses, so the caller always degrades to a notify-only push instead of
    forcing an order through.
    """
    reasons = []
    price_value = Decimal(str(price)) if price not in (None, "") else Decimal("0")
    if price_value <= 0:
        return 0, ["RISK_PRICE_MISSING"]
    if side == "SELL":
        available = int((held or {}).get("available_quantity") or 0)
        if available <= 0:
            return 0, ["RISK_T1_LOCKED" if (held or {}).get("t1_locked_quantity") else "RISK_INSUFFICIENT_SELLABLE"]
        wanted = requested if isinstance(requested, int) and requested > 0 else available
        return min(wanted, available) // 100 * 100 or available, reasons
    equity = Decimal(str(sandbox.get("total_equity") or "0"))
    cash = Decimal(str(sandbox.get("available_cash") or "0"))
    held_value = Decimal(str((held or {}).get("market_value") or "0"))
    task_amount = task.get("max_amount_per_stock")
    task_pct = task.get("max_position_pct")
    global_amount = Decimal(str(autopilot.get("max_single_order_amount", 20000.0)))
    global_pct = Decimal(str(autopilot.get("max_position_pct", 25.0)))
    amount_cap = min(Decimal(str(task_amount)), global_amount) if task_amount else global_amount
    pct_cap = min(Decimal(str(task_pct)), global_pct) if task_pct else global_pct
    room_by_pos = max(Decimal("0"), equity * pct_cap / Decimal("100") - held_value)
    lot = price_value * 100
    pending_value = sum(
        Decimal(str(order.get("limit_price") or "0"))
        * (int(order.get("quantity") or 0) - int(order.get("filled_quantity") or 0))
        for order in pending_orders
        if order.get("state") == "PENDING" and order.get("side") == "BUY"
    )
    room_by_pos = max(Decimal("0"), room_by_pos - pending_value)
    lots = int(min(amount_cap // lot, room_by_pos // lot, cash // lot))
    if lots <= 0:
        if room_by_pos < lot:
            reasons.append("RISK_POSITION_LIMIT_EXCEEDED")
        else:
            reasons.append("RISK_INSUFFICIENT_BUDGET")
        return 0, reasons
    # Fees must fit inside the same cash budget, so walk down until they do.
    while lots > 0 and lots * lot + estimate_fees("BUY", lots * lot)["total"] > cash:
        lots -= 1
    if lots <= 0:
        return 0, reasons + ["RISK_INSUFFICIENT_BUDGET"]
    quantity = lots * 100
    if isinstance(requested, int) and requested > 0:
        quantity = min(quantity, requested // 100 * 100)
    return quantity, reasons


def tier_risk_gate(*, tier, task, sandbox, autopilot, sandbox_state, now_dt, quote, team_state=None):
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
    if _extract_quote_price(quote) is None:
        return ["RISK_QUOTE_UNAVAILABLE"]
    return []


def execute_task_tier(team_store, task, *, run_summary, sandbox_store=None, quote_fetcher=None,
                      pending_orders=None, now=None, origin_channel="background", origin_mode="scheduled"):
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
    if tier == "research_only" or sandbox_store is None:
        return outcome
    with team_store._lock:
        sandbox_state = sandbox_store.status()
        team_state = team_store._load_unlocked()
        autopilot = team_state["autopilot"]
    symbol = None
    quote = None
    decision = None
    target = task.get("run_decision") or {}
    if isinstance(target, dict) and target.get("symbol"):
        symbol, decision = target.get("symbol"), target
        if quote_fetcher is not None:
            try:
                fetched = quote_fetcher(symbol)
                if _extract_quote_price(fetched) is not None:
                    quote = fetched
            except Exception:
                quote = None
        if quote is None and target.get("suggested_price"):
            quote = {"last_price": target.get("suggested_price")}
    if symbol is None:
        # Without a concrete decision there is nothing to trade; the research
        # push is the whole result of this run.
        outcome.update(status="NO_TRADEABLE_DECISION")
        return outcome
    from aq_next.local_sandbox_paper import estimate_ashare_fees

    plan = _execution_plan(task=task, sandbox=sandbox_state, autopilot=autopilot,
                           sandbox_state=sandbox_state, team_state=team_state, quote=quote,
                           estimate_fees=estimate_ashare_fees, decision=decision, now_dt=moment)
    if plan["status"] != "READY":
        outcome.update(status="DEGRADED", reasons=plan["reasons"],
                       degraded_reason=degradation_reason(plan["reasons"]))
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
                                origin_channel=origin_channel, origin_mode=origin_mode)
        outcome.update(status="COOLDOWN_PENDING", read_only=False, cooldown=cooldown,
                       summary=(f"{run_summary}\n\n\u4ea4\u6613\u9884\u544a\uff1a{order_text}\u3002"
                                f"{seconds} \u79d2\u540e\u81ea\u52a8\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\uff08\u622a\u81f3 {expires:%H:%M:%S}\uff09\u3002"
                                "\u56de\u590d\u300c\u53d6\u6d88\u300d\u53ef\u62e6\u622a\uff0c\u4e5f\u53ef\u968f\u65f6\u8bf4\u300c\u51b7\u9759\u671f\u6539 3 \u5206\u949f\u300d\u4fee\u6539\u65f6\u957f\u3002"))
        return outcome
    # Tier 4: announce once, then submit immediately.
    execution = team_store.submit_auto_order_if_allowed(
        sandbox_store, {"command_key": f"sched-{task['task_id']}-{moment:%Y%m%d%H%M%S}",
                        **order, "execution_mode": "IMMEDIATE_OR_PENDING"},
        symbol=plan["symbol"], trigger="SCHEDULED_TASK", explicit_auto=True, now_dt=moment,
    )
    outcome.update(status="AUTO_SUBMITTED", read_only=False, execution=execution,
                   summary=f"{run_summary}\n\n\u5df2\u63a8\u9001\u544a\u77e5\u5e76\u7acb\u5373\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\uff1a{order_text}\u3002")
    return outcome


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


def _candidate(task, moment, profile_root):
    if task["status"] not in {"ACTIVE", "MISSED"} or _busy(task, moment):
        return None, None
    day = date.fromisoformat(task["run_date"]) if task["schedule_kind"] == "once" else moment.date()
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
    return task["last_status"] == "QUEUED" or (task["last_status"] == "RUNNING"
            and moment < datetime.fromisoformat(task["last_run_at"]) + _RUN_LEASE)


def _save(team_store, state):
    state["version"] += 1
    # This state-only update shares the existing store lock and atomic replace.
    team_store.dir_path.mkdir(parents=True, exist_ok=True)
    team_store._write_state_unlocked(state)


def manage_scheduled_tasks(team_store, payload: Mapping[str, Any], *, run_agent=None,
                           sandbox_store=None, quote_fetcher=None,
                           origin_channel: str = "desktop",
                           weixin_delivery_thread: str | None = None,
                           notify_weixin=True,
                           now: datetime | None = None) -> dict[str, Any]:
    action = payload.get("action", "list")
    moment = _local_time(now)
    task_id = str(payload.get("task_id") or "").strip().upper()
    result = {"ok": True, "kind": "SCHEDULED_TASK", "action": action}
    if action in {"run_now", "catch_up"}:
        if run_agent is None:
            raise LocalSandboxError("SANDBOX_TASK_RUNNER_UNAVAILABLE", "当前无法运行研判任务，请稍后再试。")
        if action == "run_now" and origin_channel == "weixin" and weixin_delivery_thread:
            queued = _claim_run(team_store, task_id, moment, action, origin_channel=origin_channel,
                                weixin_delivery_thread=weixin_delivery_thread, notify_weixin=notify_weixin)
            if queued is not None:
                task, run = queued
                team_store.update_shared_context({
                    "last_task_id": task["task_id"], "last_task_at": moment.isoformat(), "last_entity_type": "task",
                })
                from aq_next.weixin_delivery import safe_weixin_run_text

                name = safe_weixin_run_text(run["task_name"], "只读研究")
                from aq_next.weixin_durable_queue import research_ack

                return {**result, "task": task, "run": run,
                        "summary": f"{research_ack(run)}\n定时任务 · {name}"}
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
                "last_task_at": moment.isoformat(),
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
    with team_store._lock:
        state = team_store._load_unlocked()
        tasks = state["scheduled_tasks"]
        if action == "runs":
            return {**result, "runs": [
                run for run in state["scheduled_task_runs"] if not task_id or run["task_id"] == task_id
            ]}
        if action == "list":
            frequencies = {"trading_days": "交易日", "daily": "自然日", "weekly": "每周",
                           "intraday_interval": "盘中间隔"}
            statuses = {"ACTIVE": "启用", "PAUSED": "暂停", "MISSED": "漏跑", "FAILED": "失败"}
            lines = [f"{row['task_id']} · {row['name']} · "
                     f"{frequencies.get(row['schedule_kind'], row['run_date'])} {row['run_time'] or ''} · "
                     f"{statuses.get(row['status'], row['status'])}" for row in tasks]
            return {**result, "tasks": tasks, "runs": state["scheduled_task_runs"],
                    "summary": "\n".join(lines) if tasks else "还没有定时自动化任务。"}
        if action == "create":
            if len(tasks) >= MAX_TASKS:
                raise LocalSandboxError("SANDBOX_TASK_LIMIT_REACHED", "最多保留 20 条定时任务。")
            if payload.get("ask_tier") is True and "execution_tier" not in payload \
                    and not _EXPLICIT_RESEARCH.search(str(payload.get("goal") or "")):
                # Conversation entry that never named a tier: ask instead of
                # guessing which tier may move money (see resolve_pending_wizard).
                # A direct API/function call keeps creating immediately, and so
                # does a goal that already reads as pure research.
                duplicate = find_duplicate_task(tasks, payload)
                open_wizard(team_store, payload, duplicate=duplicate)
                return {**result, "ok": True, "kind": "SCHEDULE_WIZARD", "pending": True,
                        "duplicate": duplicate, "tier": "research_only",
                        "summary": wizard_prompt(team_store, payload, duplicate=duplicate),
                        "command": dict(payload)}
            task = _new_task(payload, moment)
            while any(row["task_id"] == task["task_id"] for row in tasks):
                task["task_id"] = f"TASK-{secrets.token_hex(4).upper()}"
            tasks.append(task)
        elif action in ("pause", "resume", "delete", "update", "dismiss_missed"):
            task = _find_task(tasks, task_id, required=True)
            if _busy(task, moment):
                raise LocalSandboxError("SANDBOX_TASK_ALREADY_RUNNING", "这个定时任务正在运行，请稍后查看结果。")
            if action == "delete":
                tasks.remove(task)
            elif action == "update":
                schedule_fields = ("schedule_kind", "run_time", "run_date", "weekday", "interval_minutes")
                fields = (*schedule_fields, "name", "goal", "notify_weixin", "notify_desktop")
                merged = {**task, **{key: payload[key] for key in fields if key in payload}}
                # Changing tier/caps rewrites the guardrails, not the schedule.
                merged.update({key: payload[key] for key in ("execution_tier", "max_amount_per_stock",
                                                             "max_position_pct", "cooldown_seconds")
                               if key in payload})
                edited = _new_task(merged, moment, validate_date=False)
                if any(task.get(key) != edited[key] for key in schedule_fields):
                    _new_task(merged, moment)
                    task.update(schedule_at=moment.isoformat(), last_run_day=None, last_run_slot=None)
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
                task["status"] = "PAUSED" if action == "pause" else "ACTIVE"
                if action == "resume" and task.get("missed_day"):
                    task.update(schedule_at=moment.isoformat(), missed_day=None, missed_time=None)
            task["updated_at"] = moment.isoformat()
        else:
            raise LocalSandboxError("SANDBOX_TASK_ACTION_INVALID", "不支持此定时任务操作。")
        _save(team_store, state)
    if action in {"create", "update", "pause", "resume"} and task.get("task_id"):
        team_store.update_shared_context({
            "last_task_id": task["task_id"],
            "last_task_at": moment.isoformat(),
            "last_entity_type": "task",
        })
    next_run_at = None if action == "delete" else _next_run_at(task, moment, team_store.profile_root)
    if action == "create":
        next_label = f"下次预计在 {next_run_at[:16].replace('T', ' ')}（上海时间）触发。" if next_run_at else "尚无法确定下次触发时间。"
        summary = (f"已创建任务 {task['task_id']} · {task['name']} · {_tier_label(tier_of_task(task))}。"
                   f"{next_label}{_tier_caps_text(task)}可发送「立即运行 {task['task_id']}」马上试跑。")
    else:
        verb = {"pause": "暂停", "resume": "恢复", "delete": "删除",
                "update": "更新", "dismiss_missed": "忽略漏跑"}[action]
        summary = f"已{verb}任务 {task['task_id']}。"
    return {**result, "task": task, "next_run_at": next_run_at, "summary": summary}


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
            "origin_channel": str(origin_channel or "background"),
            "origin_mode": str(origin_mode or "scheduled"),
            "notify_desktop": task.get("notify_desktop", True), "notify_weixin": task["notify_weixin"]}


def _claim_run(team_store, task_id, moment, mode, *, origin_channel="background",
               weixin_delivery_thread=None, notify_weixin=True):
    with team_store._lock:
        state = team_store._load_unlocked()
        task = _find_task(state["scheduled_tasks"], task_id, required=mode != "scheduled")
        if task is None:
            return None
        if weixin_delivery_thread and tier_of_task(task) != "research_only":
            return None
        if _busy(task, moment):
            if mode != "scheduled":
                raise LocalSandboxError("SANDBOX_TASK_ALREADY_RUNNING", "这个定时任务正在运行，请稍后查看结果。")
            return None
        if mode == "catch_up":
            slot = _missed_slot(task)
        elif mode == "run_now":
            slot = moment
        else:
            slot, missed = _candidate(task, moment, team_store.profile_root)
            if missed:
                run = _run_record(task, moment, missed, "MISSED", origin_channel="background", origin_mode="missed")
                run.update(error_code="SANDBOX_TASK_MISSED",
                           summary=f"错过计划运行时间 {missed:%Y-%m-%d %H:%M}（上海时间）。")
                task.update(status="MISSED", missed_day=run["day"], missed_time=missed.strftime("%H:%M"),
                            last_status="MISSED", last_summary=run["summary"], updated_at=run["executed_at"])
                state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"] + [run])
                _save(team_store, state)
            if slot is None:
                return None
        phase = "QUEUED" if weixin_delivery_thread else "RUNNING"
        run = _run_record(task, moment, slot, phase, origin_channel=origin_channel, origin_mode=mode)
        if weixin_delivery_thread:
            run.update(weixin_delivery_thread=weixin_delivery_thread, task_revision=task["updated_at"],
                       notify_weixin=notify_weixin)
        for prior in state["scheduled_task_runs"]:
            if prior["task_id"] == task_id and prior["status"] == "RUNNING":
                prior.update(status="INTERRUPTED", error_code="SANDBOX_TASK_INTERRUPTED",
                             summary="上次调度中断，请手动试跑。")
        task.update(last_run_at=run["executed_at"], last_status=phase, last_summary="")
        if not weixin_delivery_thread:
            task["updated_at"] = run["executed_at"]
        state["scheduled_task_runs"] = retain_task_runs(state["scheduled_task_runs"] + [run])
        _save(team_store, state)
        return {**task, "read_only": tier_of_task(task) == "research_only"}, run


def _safe_text(value, limit):
    return value[:limit] if isinstance(value, str) and not contains_sensitive_home_text(value) else None


def _attempt(run_agent, task):
    try:
        with chat_projection():
            result = run_agent(dict(task))
        return result if isinstance(result, Mapping) else {"ok": False, "error_code": "SANDBOX_TASK_RUN_FAILED"}
    except TimeoutError:
        return {"ok": False, "error_code": "SANDBOX_TASK_TIMEOUT"}
    except Exception as exc:
        code = getattr(exc, "code", None) or getattr(exc, "status_code", None)
        return {"ok": False, "error_code": str(code) if code else "SANDBOX_TASK_RUN_FAILED"}


def _run_task(team_store, task_id, run_agent, moment, *, mode="scheduled", stop=None,
              origin_channel="background", claimed=None):
    if stop and stop():
        return None
    if claimed is None:
        claimed = _claim_run(team_store, task_id, moment, mode, origin_channel=origin_channel)
    if claimed is None:
        return None
    task, run = claimed
    original_read_only = tier_of_task(task) == "research_only"
    started = clock.monotonic()
    # A claimed slot executes one turn. Within that turn, the model dispatcher
    # owns fallback; replay here would resend any completed reads and model calls.
    answer = _attempt(run_agent, {**task, "run_id": run["run_id"]})
    code = _safe_text(str(answer.get("error_code") or answer.get("code") or ""), 96)
    if stop and stop():
        return None
    if not code and answer.get("status") in {"FAILED", "ERROR", "TIMEOUT", "BLOCKED"}:
        code = _safe_text(answer.get("detail"), 96)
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
    raw_prices = answer.get("verified_prices")
    safe_prices = {}
    if isinstance(raw_prices, Mapping):
        for sym, pval in list(raw_prices.items())[:15]:
            if isinstance(sym, str) and sym.strip():
                pstr = _extract_quote_price({"last_price": pval})
                if pstr:
                    safe_prices[sym.strip().upper()] = pstr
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
               elapsed_ms=round((clock.monotonic() - started) * 1000),
               model=_safe_text(answer.get("model"), 128), tool_trace=safe_trace,
               verified_symbols=[s for s in (answer.get("verified_symbols") or ()) if isinstance(s, str)][:15],
               verified_prices=safe_prices,
               screening_candidates=safe_candidates,
               usage={key: value for key, value in usage.items()
                      if key in {"prompt_tokens", "completion_tokens", "total_tokens", "input_tokens", "output_tokens"}
                      and type(value) is int and value >= 0} if isinstance(usage, Mapping) else {})
    checkpoint = answer.get("screening_checkpoint")
    if isinstance(checkpoint, Mapping) and checkpoint.get("coverage") == "WATCHLIST":
        from aq_next.sandbox_tool_middleware import canonical_research_symbol

        run["screening_checkpoint"] = {
            "coverage": "WATCHLIST",
            "candidate_symbols": [symbol for raw in checkpoint.get("candidate_symbols", ())[:18]
                                  if (symbol := canonical_research_symbol(raw))],
            "excluded_by_rule": {key: val for key, val in (checkpoint.get("excluded_by_rule") or {}).items()
                                 if isinstance(key, str) and re.fullmatch(r"[A-Z_]{3,48}", key)
                                 and type(val) is int and 0 <= val <= 10000},
        }
    if answer.get("model_attempts"):
        from aq_next.providers.invocation_diagnostics import safe_model_attempts

        run["model_attempts"] = safe_model_attempts(answer["model_attempts"])
    fallback = answer.get("fallback_trace")
    if isinstance(fallback, Mapping) and fallback.get("trigger") in ("RATE_LIMITED", "UPSTREAM_5XX"):
        run["fallback_trace"] = {"trigger": fallback["trigger"]}
    diagnostic = answer.get("model_diagnostic")
    if isinstance(diagnostic, Mapping):
        from aq_next.providers.invocation_diagnostics import ModelErrorCode

        stage = diagnostic.get("stage")
        reason = diagnostic.get("error_code")
        http_status = diagnostic.get("http_status")
        if stage in ("FINAL_SYNTHESIS", "TOOL_EXCHANGE", "PREPARE") and reason in {e.value for e in ModelErrorCode}:
            run["model_diagnostic"] = {
                "stage": stage,
                "error_code": reason,
                "http_status": http_status if type(http_status) is int and 100 <= http_status <= 599 else None,
            }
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
        if task and task["last_run_at"] == run["executed_at"]:
            task.update(last_status=run["status"], last_summary=run["summary"])
            if mode != "run_now" or task["status"] != "MISSED":
                task.update(last_run_day=run["day"], last_run_slot=run["scheduled_at"],
                            missed_day=None, missed_time=None)
                if task["schedule_kind"] == "once" and mode != "run_now":
                    task["status"] = "PAUSED" if succeeded else "FAILED"
                elif task["status"] == "MISSED":
                    task["status"] = "ACTIVE"
        from aq_next.research.weixin_report_archive import retain_read_only_report

        retain_read_only_report(state, run, research_only=original_read_only, now=moment)
        _save(team_store, state)
    return task, run


def _ran_symbols(run):
    """Only structured, verified evidence may seed follow-up candidates."""
    from aq_next.sandbox_tool_middleware import canonical_research_symbol

    return list(dict.fromkeys(symbol for value in run.get("verified_symbols") or ()
                              if (symbol := canonical_research_symbol(value))))[:15]


_NO_BUY_SUMMARY = re.compile(
    r"空仓观望|暂不建议买入|不建议买入|无合格标的|今日观望|暂无合适标的|自选股与持仓均为空|不建议追高|暂不入场"
)
_REJECTED_NEAR_SYMBOL = re.compile(r"(?:不建议|回避|排除|太贵|高估|谨慎|放弃|剔除|暂不买)")


def _build_decision_from_run(task, run, *, quote_fetcher=None):
    """Bridge verified structured screening candidates + verified price to execute_task_tier.

    Authoritative priority:
      1) Explicit task["run_decision"] (direct test/programmatic injection)
      2) Structured screening_candidates from submit_screening_candidates (ONLY action == 'BUY';
         WATCH/AVOID or empty list explicitly returns None -> never buys rejected stocks!)
      3) Fallback to verified_symbols ONLY when structured sink wasn't called AND prose has
         no no-buy/rejection signal around the symbol.
    """
    existing = task.get("run_decision")
    if isinstance(existing, dict) and existing.get("symbol"):
        return existing
    symbol = None
    candidates = run.get("screening_candidates")
    if isinstance(candidates, list):
        buy_row = next(
            (row for row in candidates
             if isinstance(row, Mapping) and str(row.get("action") or "").upper() == "BUY"
             and isinstance(row.get("symbol"), str) and row["symbol"].strip()),
            None,
        )
        if buy_row is None:
            return None
        symbol = buy_row["symbol"].strip().upper()
    else:
        summary_text = str(run.get("summary") or "")
        if _NO_BUY_SUMMARY.search(summary_text):
            return None
        verified = [
            str(sym).strip().upper() for sym in (run.get("verified_symbols") or ())
            if isinstance(sym, str) and sym.strip()
        ]
        for cand in verified:
            pos = summary_text.upper().find(cand)
            if pos >= 0:
                window = summary_text[max(0, pos - 16):pos + len(cand) + 20]
                if _REJECTED_NEAR_SYMBOL.search(window):
                    continue
            symbol = cand
            break
    if not symbol:
        return None
    price_str = None
    if quote_fetcher is not None:
        try:
            price_str = _extract_quote_price(quote_fetcher(symbol), side="BUY")
        except Exception:
            price_str = None
    if price_str is None:
        verified_prices = run.get("verified_prices") or {}
        if isinstance(verified_prices, Mapping):
            price_str = _extract_quote_price({"last_price": verified_prices.get(symbol)})
    decision = {"symbol": symbol, "action": "BUY"}
    if price_str is not None:
        decision["suggested_price"] = price_str
    return decision


def _finalize_task_run(team_store, task, run, *, sandbox_store=None, quote_fetcher=None,
                       moment=None, mode="scheduled", origin_channel="background"):
    """Single post-processing pipeline shared by scheduled, run_now and catch_up runs."""
    if task is None or run is None or run.get("status") != "COMPLETED":
        return run
    detected = _local_time(moment)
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
    tier = tier_of_task(effective_task)
    stepped_down = False
    if tier != "research_only" and sandbox_store is not None:
        decision = _build_decision_from_run(effective_task, run, quote_fetcher=quote_fetcher)
        if decision is not None:
            effective_task["run_decision"] = decision
        if mode == "run_now" and tier == "notify_then_auto_immediate":
            # Manual rehearsal of a Tier-4 task automatically steps down to a cooldown
            # window so a test run never fires an irreversible immediate order by mistake.
            effective_task["execution_tier"] = "notify_then_auto_cooldown"
            stepped_down = True
    outcome = execute_task_tier(
        team_store, effective_task, run_summary=run.get("summary") or "",
        sandbox_store=sandbox_store, quote_fetcher=quote_fetcher, now=detected,
        origin_channel=origin_channel, origin_mode=mode,
    )
    if stepped_down and outcome.get("status") == "COOLDOWN_PENDING":
        outcome["summary"] = (
            (outcome.get("summary") or "")
            + "\n（4 档手动试跑已自动降级为冷静期保护，回复「取消」可拦截）"
        )
    elif outcome.get("status") == "DEGRADED" and outcome.get("degraded_reason"):
        outcome["summary"] = (
            (outcome.get("summary") or run.get("summary") or "")
            + f"\n\n风控降级（仅研判推送，未下模拟单）：{outcome['degraded_reason']}。"
        )
    run["tier_outcome"] = outcome
    if outcome.get("summary") and outcome["summary"] != run.get("summary"):
        run["summary"] = outcome["summary"]
    with team_store._lock:
        state = team_store._load_unlocked()
        for row in state["scheduled_task_runs"]:
            if row["run_id"] == run["run_id"]:
                row.update(tier_outcome=outcome, summary=run.get("summary"))
                break
        stored_task = _find_task(state["scheduled_tasks"], task["task_id"])
        if stored_task and stored_task.get("last_run_at") == run.get("executed_at"):
            stored_task["last_summary"] = run.get("summary") or ""
        state["version"] = int(state.get("version", 1)) + 1
        team_store._save_unlocked(state)
    return run


def weixin_run_due(run, moment):
    if not run.get("weixin_delivery_thread"):
        return False
    if run["status"] == "QUEUED":
        return True
    lease = timedelta(seconds=120) if run.get("origin_mode") == "ad_hoc" else _RUN_LEASE
    return (run["status"] == "RUNNING" and
            moment >= datetime.fromisoformat(run.get("started_at") or run["executed_at"]) + lease)


def _claim_queued_weixin_run(team_store, moment):
    with team_store._lock:
        state = team_store._load_unlocked()
        dirty = False
        claim = None
        for run in state["scheduled_task_runs"]:
            if not weixin_run_due(run, moment):
                continue
            task = _find_task(state["scheduled_tasks"], run["task_id"])
            ad_hoc = run.get("origin_mode") == "ad_hoc"
            if ad_hoc and run["status"] == "QUEUED" and run.get("ad_hoc_goal"):
                run.update(status="RUNNING", started_at=moment.isoformat(), executed_at=moment.isoformat())
                claim = ({"task_id": run["task_id"], "goal": run["ad_hoc_goal"], "read_only": True,
                          "execution_tier": "research_only", "ad_hoc_kind": run.get("ad_hoc_kind"),
                          "weixin_delivery_thread": run["weixin_delivery_thread"]}, dict(run))
                dirty = True
                break
            pinned_task = (task and task.get("updated_at") == run.get("task_revision")
                           and tier_of_task(task) == "research_only")
            if run["status"] == "QUEUED" and pinned_task:
                run.update(status="RUNNING", started_at=moment.isoformat(), executed_at=moment.isoformat())
                task.update(last_status="RUNNING", last_run_at=run["executed_at"])
                claim = ({**task, "read_only": True, "weixin_delivery_thread": run["weixin_delivery_thread"]}, dict(run))
            else:
                run.update(status="INTERRUPTED", error_code="SANDBOX_TASK_INTERRUPTED",
                           summary="任务中断或设置已变化，未重新运行。可在核对后再次发起。")
                if task and task.get("last_run_at") == run["executed_at"]:
                    task.update(last_status="INTERRUPTED", last_summary=run["summary"])
            dirty = True
            if claim:
                break
        if dirty:
            _save(team_store, state)
        return claim


def run_due_scheduled_tasks(team_store, *, run_agent, now: datetime | None = None, stop=None,
                            sandbox_store=None, quote_fetcher=None) -> list[dict[str, Any]]:
    detected = _local_time(now)
    claimed = _claim_queued_weixin_run(team_store, detected) if not (stop and stop()) else None
    results = []
    if claimed:
        mode = "ad_hoc" if claimed[0].get("ad_hoc_kind") else "run_now"
        queued = _run_task(team_store, claimed[0]["task_id"], run_agent, detected, mode=mode,
                           stop=stop, origin_channel="weixin", claimed=claimed)
        if queued:
            task, run = queued
            if mode == "ad_hoc":
                results.append(run)  # Never enters any tier executor or touches account order state.
            else:
                results.append(_finalize_task_run(
                    team_store, task, run, sandbox_store=sandbox_store, quote_fetcher=quote_fetcher,
                    moment=detected, mode=mode, origin_channel="weixin",
                ))
    with team_store._lock:
        tasks = team_store._load_unlocked()["scheduled_tasks"]
    due = [task["task_id"] for task in tasks if should_poll_scheduled_task(task, detected, team_store.profile_root)]
    if not due:
        return results
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="sandbox-scheduled") as pool:
        futures = [pool.submit(copy_context().run, _run_task, team_store, task_id, run_agent, detected, stop=stop,
                               origin_channel="background")
                   for task_id in due]
        finished = [result for future in futures if (result := future.result())]
    for task, run in finished:
        if task is None or run is None:
            continue
        run = _finalize_task_run(
            team_store, task, run, sandbox_store=sandbox_store, quote_fetcher=quote_fetcher,
            moment=detected, mode="scheduled", origin_channel="background",
        )
        results.append(run)
    return results


def sweep_due_cooldowns(team_store, sandbox_store, *, now=None, quote_fetcher=None) -> list[dict[str, Any]]:
    """Submit every cooldown whose window elapsed; cancellation already won."""
    from aq_next.local_sandbox_paper import estimate_ashare_fees

    moment = _local_time(now)
    submitted = []
    for row in due_cooldowns(team_store, now=moment):
        order = dict(row.get("order") or {})
        with team_store._lock:
            state = team_store._load_unlocked()
            sandbox_state = sandbox_store.status()
            autopilot = state["autopilot"]
            task = next((item for item in state["scheduled_tasks"]
                         if item["task_id"] == row.get("task_id")), None)
        held = next((item for item in sandbox_state.get("positions") or ()
                     if item.get("symbol") == order.get("symbol")), None)
        blocked = tier_risk_gate(tier="notify_then_auto_cooldown", task=task or {},
                                 sandbox=sandbox_state, autopilot=autopilot,
                                 sandbox_state=sandbox_state, team_state=state, now_dt=moment,
                                 quote={"last_price": order.get("limit_price")})
        quantity, reasons = (0, blocked) if blocked else compute_tier_quantity(
            side=order.get("side", "BUY"), price=order.get("limit_price"), sandbox=sandbox_state,
            task=task or {}, autopilot=autopilot, held=held,
            pending_orders=sandbox_state.get("orders") or (), estimate_fees=estimate_ashare_fees,
        )
        status, detail = "EXECUTED", ""
        if quantity <= 0:
            status = "DEGRADED"
            detail = degradation_reason(reasons)
        else:
            try:
                team_store.submit_auto_order_if_allowed(
                    sandbox_store, {"command_key": f"cld-{row['cooldown_id']}", **order,
                                    "quantity": quantity, "execution_mode": "IMMEDIATE_OR_PENDING"},
                    symbol=order["symbol"], trigger="SCHEDULED_TASK", explicit_auto=True, now_dt=moment,
                )
            except LocalSandboxError as exc:
                status, detail = "FAILED", str(exc)
        with team_store._lock:
            state = team_store._load_unlocked()
            for item in state.get("scheduled_cooldowns") or []:
                if item.get("cooldown_id") == row["cooldown_id"]:
                    item.update(status=status, settled_at=moment.isoformat(),
                                settled_quantity=quantity, settled_detail=detail)
                    break
            state["version"] = int(state.get("version", 1)) + 1
            team_store._save_unlocked(state)
        submitted.append({"cooldown_id": row["cooldown_id"], "status": status,
                          "quantity": quantity, "detail": detail,
                          "summary": (f"\u51b7\u9759\u671f\u5230\u671f\uff1a{order.get('symbol')} "
                                      f"{quantity} \u80a1\u5df2\u63d0\u4ea4\u6a21\u62df\u59d4\u6258\u3002"
                                      if status == "EXECUTED" else
                                      f"\u51b7\u9759\u671f\u5230\u671f\u4f46\u672a\u4e0b\u5355\uff1a{detail}")})
    return submitted
