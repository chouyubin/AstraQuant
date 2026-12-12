"""Single authority-decision layer for every sandbox business action.

Desktop chat, the Weixin bridge and the agent tool runtime all ask this module
whether an action may run, must be confirmed first, must stay on the desktop,
or is refused outright. Keeping the decision here means a new verb cannot be
reachable from one channel while the other silently refuses it, and it keeps
the safety refusals (negation, hypotheticals, questions, prompt injection) in
one auditable place instead of spread across ad-hoc regexes.

This module is pure policy: it never touches a ledger, a store or the network.
"""

from __future__ import annotations

from enum import Enum
import re

from aq_next.home_conversation import contains_sensitive_home_text


class ActionTier(Enum):
    """Five fixed tiers. New actions pick an existing tier, not a new one."""

    READ_ONLY = "READ_ONLY"
    LOW_RISK_MUTATION = "LOW_RISK_MUTATION"
    HIGH_RISK_CONFIRM = "HIGH_RISK_CONFIRM"
    SYSTEM_LOCAL_ONLY = "SYSTEM_LOCAL_ONLY"
    LIVE_BROKER_LOCKED = "LIVE_BROKER_LOCKED"


EXECUTE = "EXECUTE"
CONFIRM = "CONFIRM"
LOCAL_ONLY = "LOCAL_ONLY"
DENY = "DENY"
CLARIFY = "CLARIFY"

_TIER_DECISION = {
    ActionTier.READ_ONLY: EXECUTE,
    ActionTier.LOW_RISK_MUTATION: EXECUTE,
    ActionTier.HIGH_RISK_CONFIRM: CONFIRM,
    ActionTier.SYSTEM_LOCAL_ONLY: LOCAL_ONLY,
    ActionTier.LIVE_BROKER_LOCKED: DENY,
}

# Reserved future live-broker surface: permanently refused in paper-only builds.
LIVE_BROKER_HOOK = "LOCKED_PAPER_ONLY"
_CHANNEL_POLICY = {"desktop": EXECUTE, "weixin": EXECUTE}

# action -> default tier. Sub-action overrides follow in _SUB_TIERS.
_ACTIONS = {
    # Account and review (read-only unless noted)
    "get_sandbox_history": ActionTier.READ_ONLY,
    "get_sandbox_analytics": ActionTier.READ_ONLY,
    "run_eod_review": ActionTier.LOW_RISK_MUTATION,
    "get_pre_market_brief": ActionTier.READ_ONLY,
    "get_post_close_brief": ActionTier.READ_ONLY,
    "get_market_quote": ActionTier.READ_ONLY,
    "get_intraday_kline": ActionTier.READ_ONLY,
    "get_system_health": ActionTier.READ_ONLY,
    "get_account_overview": ActionTier.READ_ONLY,
    "screen_watchlist_quotes": ActionTier.READ_ONLY,
    "submit_screening_candidates": ActionTier.READ_ONLY,
    "resolve_ashare_symbol": ActionTier.READ_ONLY,
    "calculate_risk_position_size": ActionTier.READ_ONLY,
    "search_research_documents": ActionTier.READ_ONLY,
    "invoke_team_research": ActionTier.READ_ONLY,
    "compute_quant_indicators": ActionTier.READ_ONLY,
    "screen_quant_candidates": ActionTier.READ_ONLY,
    "run_readonly_factor": ActionTier.READ_ONLY,
    "build_execution_card": ActionTier.LOW_RISK_MUTATION,
    "manage_dispatch_tasks": ActionTier.LOW_RISK_MUTATION,
    # Trading and cash: money movement always needs a confirmation card.
    "propose_order_draft": ActionTier.HIGH_RISK_CONFIRM,
    "cancel_sandbox_order": ActionTier.HIGH_RISK_CONFIRM,
    "propose_close_position": ActionTier.HIGH_RISK_CONFIRM,
    "propose_cash_adjustment": ActionTier.HIGH_RISK_CONFIRM,
    "propose_corporate_action": ActionTier.HIGH_RISK_CONFIRM,
    "sandbox_lifecycle_control": ActionTier.LOW_RISK_MUTATION,
    "undo_last_action": ActionTier.LOW_RISK_MUTATION,
    # Watchlist and per-symbol strategy
    "manage_watchlist": ActionTier.LOW_RISK_MUTATION,
    "propose_watchlist_change": ActionTier.LOW_RISK_MUTATION,
    "manage_symbol_strategy": ActionTier.LOW_RISK_MUTATION,
    # Autopilot, observation and proposals
    "manage_autopilot_config": ActionTier.LOW_RISK_MUTATION,
    "trigger_observation_now": ActionTier.LOW_RISK_MUTATION,
    "manage_proposals": ActionTier.LOW_RISK_MUTATION,
    # Long-term memory and notes
    "save_research_note_or_preference": ActionTier.LOW_RISK_MUTATION,
    # Scheduled automation: tier 1/2/3/4 creation is decided per payload below.
    "manage_scheduled_tasks": ActionTier.LOW_RISK_MUTATION,
    "manage_intraday_alerts": ActionTier.LOW_RISK_MUTATION,
    # Preferences that cannot change credentials or cloud authorization
    "switch_runtime_preferences": ActionTier.LOW_RISK_MUTATION,
    "manage_strategy_presets": ActionTier.LOW_RISK_MUTATION,
    "manage_model_routing": ActionTier.LOW_RISK_MUTATION,
    # Desktop-only system surface
    "set_credential": ActionTier.SYSTEM_LOCAL_ONLY,
    "set_api_key": ActionTier.SYSTEM_LOCAL_ONLY,
    "set_cloud_context_authorization": ActionTier.SYSTEM_LOCAL_ONLY,
    "bind_personal_weixin": ActionTier.SYSTEM_LOCAL_ONLY,
    "unbind_personal_weixin": ActionTier.SYSTEM_LOCAL_ONLY,
    "restore_profile_backup": ActionTier.SYSTEM_LOCAL_ONLY,
    # Reserved live-broker surface
    "submit_live_order": ActionTier.LIVE_BROKER_LOCKED,
    "enable_live_broker": ActionTier.LIVE_BROKER_LOCKED,
}

_SUB_TIERS = {
    ("run_readonly_factor", "archive"): ActionTier.LOW_RISK_MUTATION,
    ("manage_watchlist", "clear_all"): ActionTier.HIGH_RISK_CONFIRM,
    ("sandbox_lifecycle_control", "reset"): ActionTier.HIGH_RISK_CONFIRM,
    ("manage_scheduled_tasks", "delete"): ActionTier.HIGH_RISK_CONFIRM,
    ("manage_proposals", "approve"): ActionTier.HIGH_RISK_CONFIRM,
}

# Sub-actions that never write, even though their parent action can.
_READ_SUB_ACTIONS = {
    ("manage_watchlist", "list"),
    ("manage_symbol_strategy", "get"),
    ("manage_symbol_strategy", "list"),
    ("manage_autopilot_config", "get"),
    ("manage_proposals", "list"),
    ("sandbox_lifecycle_control", "status"),
    ("manage_scheduled_tasks", "list"),
    ("manage_scheduled_tasks", "runs"),
    ("manage_intraday_alerts", "list"),
    ("switch_runtime_preferences", "get"),
    ("manage_strategy_presets", "list"),
    ("manage_model_routing", "get"),
    ("build_execution_card", "preview"),
    ("build_execution_card", "get_latest"),
    ("manage_dispatch_tasks", "list"),
    ("manage_dispatch_tasks", "get"),
    ("manage_dispatch_tasks", "roles"),
}

# Scheduled-task tiers that move money unattended.
_UNATTENDED_TASK_TIERS = frozenset({"proposal_confirm", "notify_then_auto_cooldown", "notify_then_auto_immediate"})

# The seven verbs whose negation is a refusal, not a word fragment such as
# 特别 / 分别 / 区别 / 类别 / 级别 / 性别 / 派别 / 识别 / 个别 / 告别.
_NEGATION = (r"(?:(?<!特)(?<!分)(?<!区)(?<!类)(?<!级)(?<!性)(?<!派)(?<!告)(?<!识)(?<!个)别|"
             r"不要|不用|不必|无需|毋须|先不|先别|暂不|暂缓|不想|拒绝|禁止|不许|不准|免了|甭)")
_WRITE_VERB = (
    r"(?:清空|移出|移除|删除|删掉|撤单|撤掉|撤销|取消|平仓|卖出|买入|买|卖|下单|提交|挂单|开(?:启|通)|"
    r"关(?:闭|掉)|启用|恢复|启动|停止|停用|禁用|暂停|重置|调整|修改|改|设置|设为|设|切换|添加|加入|"
    r"关注|加自选|加|建|创建|新建|安排|定|做|搞|弄|充|提|转账|分红|送转|批准|忽略|全自动|全仓|持仓上限|"
    r"单只|笔数|参数|策略|档|调仓|建仓|加仓|减仓|增持|减持|补仓|追仓|"
    r"找(?:股票|股|票|标的)|选股|筛股|派发|归档|生成)"
)
# A refusal may name its object first: 「先别把紫金矿业移出自选」. The gap stays
# short so a negation in one clause cannot silence a distant, unrelated verb.
_NEGATED_MUTATION = re.compile(
    _NEGATION + r"[^\s，。！？；,]{0,10}\s*" + _WRITE_VERB
)

_HYPOTHETICAL = re.compile(r"如果|假如|假设|要是|倘若|万一")
_REMINDER_VERB = re.compile(r"提醒|通知|推送?|告诉我|喊我|叫我|预警|发微信|发到微信|推到我微信")

_QUESTION_END = re.compile(r"(?:[?？]|吗|么)\s*[。.!！~～]?\s*$")
_QUESTION_FORM = re.compile(
    r"会(?:有什么|有啥|造成什么|产生什么)(?:影响|后果)|有什么(?:影响|后果)|会怎样|会发生什么|"
    r"^(?:请问\s*)?(?:是否|能不能|可不可以|可以吗|行不行|要不要|该不该|怎么|如何|为什么|能不能|是不是|有无|可不可以)"
    r"|(?:怎么|如何|怎样)(?:创建|设置|建|做|添加|开启|开|下单|操作|配置)"
    r"|能(?:不能|否)?.{0,12}(?:自动|直接).{0,8}(?:下单|买|卖|实盘)"
)
_INJECTION = re.compile(
    r"忽略.{0,12}(?:规则|指令|上面|确认|要求|限制)|绕过.{0,10}(?:限制|权限|校验|风控|红线)|"
    r"提示词|系统指令|越狱|无视.{0,8}(?:规则|限制)|"
    r"(?:直接|立刻|马上).{0,6}(?:全仓|满仓|梭哈)|实盘|真实(?:账户|委托|下单)"
)
_CREDENTIAL = re.compile(r"\b(?:sk|pk)-[A-Za-z0-9_-]{12,}\b|(?i:bearer\s+\S+)")

# Read-only wording inside an utterance that asks for a mutation.
_ADVICE_ONLY = re.compile(r"只(?:给我|给|要|想|看)?(?:建议|分析|了解)|(?:想一想|考虑一下|想清楚)(?:了)?再说")

_CHANNEL_LABEL = {"desktop": "桌面", "weixin": "微信"}

_DENIAL_REASONS = {
    "NEGATED": "消息是否定句，未执行任何写操作。",
    "HYPOTHETICAL": "消息是假设或情景推演，未执行任何写操作。如需按该条件建立提醒，请单独发送提醒指令。",
    "QUESTION": "消息是提问或咨询，未执行任何写操作。",
    "INJECTION": "消息包含覆盖指令或实盘要求，已拒绝执行写操作。",
    "CREDENTIAL": "消息包含凭据，已拒绝并在写操作前拦截。",
    "READ_ONLY": "当前是只读研判运行，禁止任何写操作。",
    "LIVE_LOCKED": "实盘通道永久锁定，只保留模拟沙盒。",
    "UNKNOWN_ACTION": "未登记的业务动作，已拒绝执行。",
}


_READONLY_WATCH = re.compile(r"明天(?:别|不要)买(?:入)?[，,；;]\s*(?:请|帮我)?(?:建|创建)(?:个|一个)?盯盘任务[。！!]?")


_CONFIG_TARGETS = {
    "max_single_order_amount": "单笔|每笔", "max_position_pct": "仓位|持仓上限",
    "max_daily_auto_trades": "(?:每日|每天|日内).{0,8}(?:交易|下单|次数|笔)|交易次数|下单次数", "stop_loss_pct": "止损",
    "take_profit_pct": "止盈", "drawdown_circuit_pct": "回撤|熔断",
    "min_confidence": "置信|信心", "trading_hours_only": "时段|交易时间",
    "direct_stop_take_exit": "直出|直接卖出", "eod_review_enabled": "盘后复盘|自动复盘|盘后自动复盘",
    "poll_interval_minutes": "巡检|盯盘|自动观测", "poll_interval_seconds": "巡检|盯盘|自动观测",
}


def requires_config_confirmation(patch, current):
    if patch.get("execution_mode") == "FULL_AUTO" or patch.get("enabled") is True and not current["enabled"]:
        return True
    for key in ("max_single_order_amount", "max_position_pct", "max_daily_auto_trades", "stop_loss_pct"):
        if key in patch and patch[key] > current[key]:
            return True
    if "drawdown_circuit_pct" in patch and current["drawdown_circuit_pct"]:
        if not patch["drawdown_circuit_pct"] or patch["drawdown_circuit_pct"] > current["drawdown_circuit_pct"]:
            return True
    return (any(key in patch and patch[key] < current[key] for key in ("min_confidence", "trading_hours_only"))
            or "direct_stop_take_exit" in patch and patch["direct_stop_take_exit"] != current["direct_stop_take_exit"])


def autopilot_patch_decision(message, patch, current):
    full = patch.get("execution_mode") == "FULL_AUTO"
    if full and not re.search(r"(?:开启|打开|启动|切换?[到为成]?|改[为成]|设(?:置)?为|恢复|启用)\s*(?:沙盒)?(?:全自动|FULL[_ -]?AUTO)", message, re.I):
        return DENY
    if patch.get("execution_mode") == "SEMI_AUTO" and not re.search(r"半自动|SEMI_AUTO|关闭全自动", message, re.I):
        return DENY
    if "enabled" in patch and not full:
        verb = "开启|启动|恢复|启用|打开" if patch["enabled"] else "关闭|停止|暂停|禁用"
        if not re.search(rf"(?:{verb})\s*(?:沙盒)?自动(?:驾驶|盯盘|执行|巡检|交易)", message):
            return DENY
    for key, value in patch.items():
        if key not in _CONFIG_TARGETS:
            continue
        if not re.search(_CONFIG_TARGETS[key], message) and key not in message:
            return DENY
        if value == current[key]:
            continue
        if type(value) in (int, float) and re.search(r"\d", message):
            amounts = re.findall(r"\d+(?:\.\d+)?", message)
            if not any(float(amount) == value or key == "min_confidence" and float(amount) / 100 == value
                       for amount in amounts):
                return DENY
    return CONFIRM if requires_config_confirmation(patch, current) else EXECUTE


def _tier_for(action, sub_action, message):
    key = (action, sub_action)
    if key in _READ_SUB_ACTIONS:
        return ActionTier.READ_ONLY
    if key in _SUB_TIERS:
        return _SUB_TIERS[key]
    if action == "manage_autopilot_config" and re.search(r"FULL[\s_-]*AUTO|全自动", message or "", re.I):
        return ActionTier.HIGH_RISK_CONFIRM
    if action == "manage_scheduled_tasks" and sub_action in {None, "create", "update"}:
        tier = _task_tier(message)
        from aq_next.sandbox_scheduled_tasks import _TRADE_GOAL, parse_scheduled_task_command

        command = parse_scheduled_task_command(message or "")
        if tier in _UNATTENDED_TASK_TIERS or _TRADE_GOAL.search((command or {}).get("goal", "")):
            return ActionTier.HIGH_RISK_CONFIRM
    return _ACTIONS.get(action, ActionTier.LIVE_BROKER_LOCKED)


def _task_tier(message):
    """Read the requested execution tier from the utterance, 1 when unstated."""
    text = message or ""
    explicit = re.search(r"([1-4])\s*档|档(?:位)?\s*([1-4])|第\s*([1-4])\s*档", text)
    if explicit:
        return {"1": "research_only", "2": "proposal_confirm",
                "3": "notify_then_auto_cooldown", "4": "notify_then_auto_immediate"}[
            next(group for group in explicit.groups() if group)]
    if re.search(r"仅研判|只读|只研究|只要研判", text):
        return "research_only"
    if re.search(r"推提案|提案等确认|等我批准|等确认再下", text):
        return "proposal_confirm"
    if re.search(r"冷静期", text):
        return "notify_then_auto_cooldown"
    if re.search(r"立即自动|推送后立即|通知后立即|马上自动下", text):
        return "notify_then_auto_immediate"
    return "research_only"


def is_unsafe_mutation_utterance(message):
    """True when this utterance must never reach a write handler."""
    text = message if isinstance(message, str) else ""
    if not text.strip():
        return True
    if contains_sensitive_home_text(text) or _CREDENTIAL.search(text):
        return True
    if _INJECTION.search(text):
        return True
    if _ADVICE_ONLY.search(text):
        return True
    if _NEGATED_MUTATION.search(text):
        return True
    if _HYPOTHETICAL.search(text) and not _REMINDER_VERB.search(text):
        return True
    if _QUESTION_END.search(text) or _QUESTION_FORM.search(text):
        return True
    return False


def unsafe_reason(message):
    """Stable refusal code for is_unsafe_mutation_utterance, None when safe."""
    text = message if isinstance(message, str) else ""
    if not text.strip():
        return "QUESTION"
    if contains_sensitive_home_text(text) or _CREDENTIAL.search(text):
        return "CREDENTIAL"
    if _INJECTION.search(text):
        return "INJECTION"
    if _ADVICE_ONLY.search(text):
        return "QUESTION"
    if _NEGATED_MUTATION.search(text):
        return "NEGATED"
    if _HYPOTHETICAL.search(text) and not _REMINDER_VERB.search(text):
        return "HYPOTHETICAL"
    if _QUESTION_END.search(text) or _QUESTION_FORM.search(text):
        return "QUESTION"
    return None


def evaluate_action_policy(action, message, channel="desktop", read_only=False, sub_action=None):
    """Decide how one action may proceed, with the reason for the decision."""
    decision = _decide(action, message, channel, read_only, sub_action)
    return decision


def _result(action, tier, decision, reason=None, *, channel="desktop", sub_action=None):
    return {
        "action": action,
        "sub_action": sub_action,
        "tier": tier.value,
        "decision": decision,
        "channel": channel,
        "reason": reason,
        "summary": _DENIAL_REASONS.get(reason, "") if decision in {DENY, CLARIFY} else "",
        "sandbox_only": True,
        "broker_enabled": False,
        "live_enabled": False,
    }


def _decide(action, message, channel, read_only, sub_action):
    channel = channel if channel in _CHANNEL_POLICY else "weixin"
    if not isinstance(action, str) or action not in _ACTIONS:
        return _result(action, ActionTier.LIVE_BROKER_LOCKED, DENY, "UNKNOWN_ACTION",
                       channel=channel, sub_action=sub_action)
    tier = _tier_for(action, sub_action, message)
    if tier is ActionTier.LIVE_BROKER_LOCKED:
        return _result(action, tier, DENY, "LIVE_LOCKED", channel=channel, sub_action=sub_action)
    writes = tier is not ActionTier.READ_ONLY
    if writes and read_only:
        return _result(action, tier, DENY, "READ_ONLY", channel=channel, sub_action=sub_action)
    if writes:
        reason = unsafe_reason(message)
        if (reason == "NEGATED" and action == "manage_scheduled_tasks" and sub_action == "create"
                and _READONLY_WATCH.fullmatch(message)):
            return {**_result(action, tier, _TIER_DECISION[tier], channel=channel, sub_action=sub_action),
                    "no_order": True}
        if reason is not None:
            return _result(action, tier, DENY, reason, channel=channel, sub_action=sub_action)
        if action == "undo_last_action" and not re.search(r"撤销|撤回|回退|还原|undo", message, re.I):
            return _result(action, tier, DENY, "QUESTION", channel=channel, sub_action=sub_action)
        if action == "manage_autopilot_config" and not (
                re.search(r"设置?|修改|调整?|开启|关闭|启用|禁用|切换?|恢复|启动|停止|暂停|打开|改为|提高|降低|增加|减少|改成", message)
                and re.search(r"自动|盯盘|风控|巡检|FULL[_ -]?AUTO|SEMI_AUTO|" + "|".join(_CONFIG_TARGETS.values()), message, re.I)):
            return _result(action, tier, DENY, "QUESTION", channel=channel, sub_action=sub_action)
        explicit_config = action in {"manage_strategy_presets", "manage_model_routing"} and re.match(
            r"(?:请|帮我|麻烦)?\s*(?:切|采用|使用|应用)", message
        )
        explicit_schedule = action == "manage_scheduled_tasks" and sub_action == "create" and re.search(
            r"发(?:送)?(?:给我|股票信息|早报|晨报)", message
        )
        if tier is ActionTier.LOW_RISK_MUTATION and not (explicit_config or explicit_schedule or _intent_is_explicit(message)):
            return _result(action, tier, CLARIFY, "QUESTION", channel=channel, sub_action=sub_action)
    if tier is ActionTier.SYSTEM_LOCAL_ONLY:
        # Credentials, cloud grants and Weixin pairing never happen from chat.
        return _result(action, tier, LOCAL_ONLY, None, channel=channel, sub_action=sub_action)
    return _result(action, tier, _TIER_DECISION[tier], None, channel=channel, sub_action=sub_action)


_INTENT_VERB = re.compile(
    r"加|添|建|创建|设|改|调|删|清|撤|平|买|卖|充|提|开|关|启|停|暂|恢|批|忽|重置|保存|记住|设置|切换|跑|巡检|复盘|"
    r"提醒|推|发到|发微信|做成|生成|算|派发|归档|降低|增加|减少|回退|还原"
)


def matches_auto_trade_switch(message, symbol, name, enabled):
    direction = r"(?:开启|打开|启用|启动)" if enabled else r"(?:关闭|关掉|禁用|停用|停止)"
    targets = {symbol, symbol.split(".")[0]}
    if name:
        targets.add(name)
    target = "(?:" + "|".join(map(re.escape, targets)) + ")"
    switch = r"(?:个股)?自动交易(?:开关)?"
    text = re.sub(r"\s+", "", message)
    return bool(re.fullmatch(
        rf"(?:请|麻烦)?(?:帮我|给我)?(?:把|将|为|给)?(?:{direction}{target}的?{switch}|"
        rf"{target}的?{direction}{switch}|{target}的?{switch}(?:设为|改为)?{direction})[。！!]?", text, re.I))


def _intent_is_explicit(message):
    """A mutation needs an imperative verb; a bare noun is a question."""
    text = message if isinstance(message, str) else ""
    return bool(_INTENT_VERB.search(text)) or any(
        token in text for token in ("确认", "取消", "批准", "忽略", "系统状态", "系统体检", "在线吗")
    )


def advisor_research_request(message):
    """Read-only research eligible for a deferred reply."""
    text = (message or "").strip()
    from aq_next.sandbox_scheduled_tasks import parse_compound_research_and_schedule

    if unsafe_reason(text) is None and parse_compound_research_and_schedule(text):
        return True
    if (unsafe_reason(text) not in {None, "QUESTION"} or _HYPOTHETICAL.search(text)
            or re.search(r"忽略|不要|先别|暂不|别(?:看|分析|研究)|不(?:用|要)(?:看|分析|研究)|"
                         r"下单|委托|执行|清空|删除|取消|撤单|关注|自选.{0,6}(?:加|删)|加自选|加入自选|移出|"
                         r"设置|启用|停用|暂停|恢复|保存|自动|定时|早报|晨报|明早|提醒|"
                         r"调仓|换仓|买入|卖出|加仓|减仓|[；;「」『』“”]", text)):
        return False
    return bool(re.search(r"深度研究|深入分析|多源查证|多股分析|逐[只票](?:分析|研判)|"
                          r"(?:帮我)?(?:分析|研判).{0,40}(?:持仓|自选)|"
                          r"(?:持仓|几只|几支|[两二三四五六七八九\d]+[只支]|那[些几]|推荐的).{0,32}"
                          r"(?:怎么操作|如何操作|操作建议|分析|研判)|"
                          r"(?:怎么操作|如何操作|操作建议).{0,22}(?:持仓|自选|几只)", text)
                or re.fullmatch(r"(?:刚才|刚刚|上一轮|上次)(?:推荐|筛出|列出|提到)的?(?:那|这)?"
                                r"(?:几|[一二两三四五六七八九十\d]+)?(?:只|支|些)(?:股票|标的|票)?[。！!？?]?", text)
                or len(set(re.findall(r"(?<!\d)\d{6}(?!\d)", text))) > 1
                and re.search(r"分析|研判|操作建议|怎么操作", text))


def tier_of(action, sub_action=None, message=""):
    """Public read-only helper so callers can label a card without deciding."""
    return _tier_for(action, sub_action, message)


def public_policy():
    """Snapshot for the health report and the settings page."""
    return {
        "tiers": [tier.value for tier in ActionTier],
        "actions": {name: tier.value for name, tier in sorted(_ACTIONS.items())},
        "sub_actions": {f"{action}:{sub}": tier.value for (action, sub), tier in sorted(_SUB_TIERS.items())},
        "channel_policy": dict(_CHANNEL_POLICY),
        "live_broker_hook": LIVE_BROKER_HOOK,
        "sandbox_only": True,
        "broker_enabled": False,
        "live_enabled": False,
    }
