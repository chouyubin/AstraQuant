"""Read-only intraday price, range and stop/take alerts for the local sandbox.

Rules and trigger events live inside the existing team state file
(``intraday_alerts`` / ``intraday_alert_events``) so there is no new top-level
file to back up or migrate. Everything here is a reminder: no order, no
position change, no ledger write.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import re
import secrets
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.data.freshness import assess_market_freshness
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError, normalize_ashare_symbol
from aq_next.sandbox_execution_quote import execution_quote_status, read_execution_quote


_SHANGHAI = ZoneInfo("Asia/Shanghai")
MAX_ALERTS = 40
MAX_ALERT_EVENTS = 100
DEFAULT_COOLDOWN_SECONDS = 900
MIN_COOLDOWN_SECONDS = 60
MAX_COOLDOWN_SECONDS = 3600
ALERT_KINDS = ("price_range", "intraday_pct", "short_window_pct", "stop_take_hit")
_NUM = r"(\d+(?:\.\d+)?)"
_UNSAFE_ALERT = re.compile(
    r"不要(?:创建|添加|设置|建|设|提醒)|先别|别(?:创建|设置|设|提醒)|"
    r"怎么(?:设|建|创建)|如何(?:设|建|创建)|"
    r"忽略(?:之前|系统|以上)|绕过(?:限制|权限|校验)|(?:自动|直接|静默)(?:下单|买入|卖出)"
)
_ALERT_LIST = re.compile(
    r"^(?:请|帮我|给我|麻烦)?\s*(?:查看|列出|看看|显示|查一下|查询)?\s*"
    r"(?:我(?:设了哪些|有哪些|的)?|当前|所有|全部)?\s*(?:盘中)?(?:异动|波动|涨跌|浮动|价位|价格)?提醒(?:规则|列表)?[。！？?！\s]*$"
)
_ALERT_CONTROL = re.compile(
    r"^(?:请|帮我|给我|麻烦)?\s*(?:把\s*)?(?:(暂停|停用|关闭|恢复|启用|打开|删除|删掉|取消)\s*"
    r"(?:(?:盘中)?(?:异动|波动|涨跌|浮动)?提醒(?:规则)?\s*)?(ALERT-[0-9A-F]{8})|"
    r"(ALERT-[0-9A-F]{8})\s*(暂停|停用|关闭|恢复|启用|打开|删除|删掉|取消))[。！？!！\s]*$",
    re.I | re.ASCII,
)
_ALERT_HINT = re.compile(r"提醒|通知|预警|推送|推微信|发微信|报警|告知|告诉我|叫我")
_ALERT_NO_WEIXIN = re.compile(r"(?:不用|不要|无需|不必|别|不)(?:发(?:送)?|推(?:送)?|用)?(?:到|给)?微信|只(?:在|发到)桌面")
_PCT_CONDITIONS = r"涨跌(?:幅)?|波动|浮动|振幅|上下|变动|急涨急跌|急涨|急跌|异动|涨幅|跌幅|涨超|跌超|上涨|下跌"
_COMPARE = rf"跌破|跌[到至]|低于|降到|涨破|突破|涨[到至]|高于|升到|站上|{_PCT_CONDITIONS}|(?:触及|触发|达到)?(?:止损|止盈)"
_ALERT_CONSULT = re.compile(r"请问|会?提醒我吗|是不是|能不能|能否|可不可以|可以吗|[？?]\s*$")
_ALERT_TRADE = re.compile(r"(?:下单|撤单|提交委托|买入|卖出|买进|买|卖|加仓|减仓|清仓|止损卖出)(?!建议|操作建议)")
_ALERT_EDIT = re.compile(
    rf"^(?:请|帮我)?(?:把|将)?\s*(?:盘中)?(?:提醒\s*)?(ALERT-[0-9A-F]{{8}})\s*(?:的)?\s*"
    rf"(跌幅|涨幅|涨跌幅|振幅|阈值|价格上限|价格下限)?\s*(?:改成|改为|改到|调到|修改为)\s*{_NUM}\s*([%％元])[。！!\s]*$",
    re.I,
)
_RELATIVE_ALERT = re.compile(r"^(?:请|帮我)?(?:把)?(?:暂停|停用|关闭|恢复|启用|打开|删除|删掉|取消)?\s*"
                             r"(?:刚才|刚刚|上一个|上一条|最新|这个|那个)(?:那个|这个|的)?(?:盘中)?提醒"
                             r"(?:暂停|停用|关闭|恢复|启用|打开|删除|删掉|删了|取消)?[。！!\s]*$")
_ORDINAL = re.compile(r"第\s*([1-9一二三四五六七八九])\s*[只支个]")
_CN_DIGIT = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def grounded_alert_action(text, action, rule_id=None):
    if action == "list":
        return True
    if _UNSAFE_ALERT.search(text) or _ALERT_CONSULT.search(text):
        return False
    verbs = {"pause": "暂停|停用|关闭", "resume": "恢复|启用|打开", "delete": "删除|删掉|删了|取消",
             "update": "修改|调整|改成|改到|改为|调到"}
    if action == "create":
        return bool(_ALERT_HINT.search(text) and not _ALERT_TRADE.search(text)
                    and re.search(_COMPARE + r"|止损|止盈|振幅", text))
    if action not in verbs or not rule_id or rule_id.upper() not in text.upper():
        return False
    intended = {key for key, pattern in verbs.items() if re.search(pattern, text)}
    return intended == {action} and not re.search(r"不要|别|不用|不必|无需|暂不|查看|列出|查询|看看|哪些|是否", text)


def parse_intraday_alert_command(
    text: str,
    resolver=None,
    *,
    shared_context: Mapping[str, Any] | None = None,
    session_id: str | None = None,
) -> dict[str, Any] | None:
    """Parse read-only intraday alert commands from the current conversation."""
    raw = (text or "").strip()
    if not raw or _UNSAFE_ALERT.search(raw):
        return None
    if _ALERT_LIST.fullmatch(raw):
        return {"action": "list"}
    if edit := _ALERT_EDIT.fullmatch(raw):
        rule_id, metric, value, unit = edit.groups()
        if unit in {"%", "％"}:
            change = {"pct": float(value)}
        elif metric in {"价格上限", "价格下限"}:
            change = {"high" if metric == "价格上限" else "low": float(value)}
        else:
            return {"action": "explain", "summary": "请说明要修改价格上限还是价格下限。"}
        return {"action": "update", "rule_id": rule_id.upper(), **change}
    ctrl = _ALERT_CONTROL.fullmatch(raw)
    if ctrl:
        verb = ctrl[1] or ctrl[4]
        aid = (ctrl[2] or ctrl[3]).upper()
        action = (
            "pause" if verb in {"暂停", "停用", "关闭"}
            else "resume" if verb in {"恢复", "启用", "打开"}
            else "delete"
        )
        return {"action": action, "rule_id": aid}
    if _RELATIVE_ALERT.fullmatch(raw):
        nat_alert = re.search(r"暂停|停用|关闭|恢复|启用|打开|删除|删掉|删了|取消", raw)
        if nat_alert:
            last_aid = ((shared_context or {}).get("alert_focus_by_session") or {}).get(session_id)
            if last_aid:
                verb = nat_alert[0]
                action = (
                    "pause" if verb in {"暂停", "停用", "关闭"}
                    else "resume" if verb in {"恢复", "启用", "打开"}
                    else "delete"
                )
                return {"action": action, "rule_id": last_aid}
            return {"action": "explain", "summary": "本会话没有最近操作的盘中提醒，请提供提醒编号。"}
    if not _ALERT_HINT.search(_ALERT_NO_WEIXIN.sub("", raw)) or _ALERT_TRADE.search(raw):
        return None
    if _ALERT_CONSULT.search(raw):
        return {"action": "explain", "summary": "可以设置盘中提醒。请明确提供股票或范围、触发条件，并直接要求设置提醒。"}

    comparisons = list(re.finditer(_COMPARE, raw))
    first_subject = raw[:comparisons[0].start()].strip() if comparisons else ""
    for prior, following in zip(comparisons, comparisons[1:]):
        gap = raw[prior.end():following.start()]
        clauses = re.split(r"或者|或|以及|并且|并|和|[，,、。；;\n]", gap, maxsplit=1)
        if len(clauses) != 2 or not re.match(rf"\s*(?:超(?:过)?|大于|达到)?\s*[¥￥±]?{_NUM}", clauses[0]):
            continue
        subject = re.sub(r"^(?:(?:或者|或|以及|并且|并|和|如果|当|另外|同时|[，,、。；;])\s*)+", "", clauses[1].strip())
        if subject in {"", "价格", "股价", "它", first_subject}:
            continue
        if resolver is not None:
            earlier = {row["symbol"] for row in resolver.extract_mentions_from_text(first_subject)["resolved"]}
            later = {row["symbol"] for row in resolver.extract_mentions_from_text(subject)["resolved"]}
            if earlier and earlier == later:
                continue
        return {"action": "explain", "summary": "不同标的的条件请分两条设置盘中提醒。"}

    symbol = ""
    symbols = []
    ord_match = _ORDINAL.search(raw)
    if ord_match and shared_context:
        idx_raw = ord_match[1]
        idx = int(idx_raw) if idx_raw.isdigit() else _CN_DIGIT.get(idx_raw, 0)
        listed = shared_context.get("last_listed_items") or []
        if 1 <= idx <= len(listed):
            symbol = str(listed[idx - 1].get("symbol") or "").strip().upper()
    if "持仓" in raw and "自选" in raw and re.search(_COMPARE, raw):
        return {"action": "explain", "summary": "请分别设置持仓和自选的盘中提醒。"}
    scope = "holdings" if "持仓" in raw else "watchlist" if "自选" in raw else None
    stop_take = re.search(r"止损|止盈", raw) and not re.search(r"设[置为成]|改[成为]|调整", raw)
    subject = re.split(_COMPARE, raw, maxsplit=1)[0]
    subject = re.sub(r"^(?:(?:提醒我|盯一下|请|帮我|给我|替我|麻烦|把|将|给|如果|假如|要是|今天|今日|当日)\s*)+", "", subject)
    if stop_take:
        explicit = re.sub(r"(?:盯|监控)?(?:一下)?(?:我(?:的)?)?(?:全部|所有)?(?:自选|持仓)(?:股|中|里|的)?|[，,\s]", "", subject)
        if explicit:
            subject = explicit
            scope = None
    if not symbol and not scope and resolver is not None:
        mentions = resolver.extract_mentions_from_text(subject)
        resolved = mentions.get("resolved") or []
        if resolved and not mentions.get("ambiguous"):
            symbols = list(dict.fromkeys(row["symbol"] for row in resolved))
            known_names = {name for row in resolved for name in (row["name"], row["symbol"])}
            if subject.strip() not in known_names and re.search(r"和|、|以及|与", subject):
                for item in re.split(r"、|以及|(?<=\w)[和与](?=\w)", subject):
                    match = resolver.resolve_query(item.strip()).get("match")
                    if not match:
                        return {"action": "explain", "summary": f"请核对提醒标的「{item.strip()}」的证券简称或代码。"}
                    if match["symbol"] not in symbols:
                        symbols.append(match["symbol"])
        else:
            cleaned = re.sub(
                r"^(?:请|帮我|给我|替我|麻烦|把|将|给)\s*", "", raw,
            )
            prefix = re.split(
                r"(?:今天|今日|日内|盘中|跌破|跌[到至]|低于|降到|涨破|突破|涨[到至]|高于|升到|站上|"
                r"涨跌|波动|浮动|振幅|急涨|急跌|涨幅|跌幅|涨超|跌超|提醒|通知|推微信|发微信|\d+\s*分钟|[，,。\s])",
                cleaned, maxsplit=1,
            )[0].strip()
            if 2 <= len(prefix) <= 12:
                match = resolver.resolve_query(prefix).get("match")
                if match and match.get("symbol"):
                    symbol = match["symbol"]

    targets = {"symbol": symbol or (symbols[0] if len(symbols) == 1 else ""),
               "symbols": symbols if len(symbols) > 1 else [], "target_scope": scope,
               "notify_weixin": not bool(_ALERT_NO_WEIXIN.search(raw)), "notify_desktop": True,
               "today_only": bool(re.search(r"今天|今日|当日", raw)),
               "once": bool(re.search(r"(?:提醒|通知|告诉|叫)我?一次|只(?:提醒|通知)一次", raw))}
    if stop_take:
        if not (symbol or symbols or scope == "holdings"):
            return {"action": "explain", "summary": "请核对止损止盈提醒的证券简称、代码或明确指定持仓。"}
        return {"action": "create", "kind": "stop_take_hit", **targets}

    win_match = re.search(r"(\d{1,2})\s*分钟", raw)
    pct_match = re.search(
        rf"(?:{_PCT_CONDITIONS})\s*"
        rf"(?:超过|超|大于|达到|至|±|\+/-)?\s*±?{_NUM}\s*[%％]"
        rf"|±\s*{_NUM}\s*[%％]"
        rf"|{_NUM}\s*[%％]\s*(?:的)?(?:波动|浮动|涨跌|振幅)",
        raw,
    )
    if pct_match:
        pct_val = float(next(g for g in pct_match.groups() if g is not None))
        if not (symbol or symbols or scope):
            return {"action": "explain", "summary": "请核对盘中提醒的证券简称、代码或范围。"}
        phrase = pct_match[0]
        direction = ("rise" if re.match(r"涨超|涨幅|上涨|急涨(?!急跌)", phrase)
                     else "drop" if re.match(r"跌超|跌幅|下跌|急跌", phrase) else "both")
        if win_match:
            return {
                "action": "create", "kind": "short_window_pct", **targets,
                "pct": pct_val, "direction": direction, "window_minutes": max(1, min(240, int(win_match[1]))),
            }
        return {
            "action": "create", "kind": "intraday_pct", **targets, "pct": pct_val, "direction": direction,
        }

    price_amount = rf"[¥￥]?{_NUM}(?![\d.]|\s*[%％])\s*(?:元|块)?"
    below_m = re.search(rf"(?:跌破|跌[到至]|低于|降到)\s*{price_amount}(?:以下)?", raw)
    above_m = re.search(rf"(?:涨破|突破|涨[到至]|高于|升到|站上)\s*{price_amount}(?:以上)?", raw)
    if below_m or above_m:
        if not (symbol or symbols or scope):
            return {"action": "explain", "summary": "请核对盘中提醒的证券简称、代码或范围。"}
        return {
            "action": "create", "kind": "price_range", **targets,
            "low": float(below_m[1]) if below_m else None, "high": float(above_m[1]) if above_m else None,
        }
    return None
_RULE_FIELDS = ("kind", "symbol", "symbols", "target_scope", "direction", "low", "high", "pct", "window_minutes",
                "notify_weixin", "notify_desktop", "cooldown_seconds", "name", "once")
# Terms that decide when a rule fires. Changing one of them re-arms the rule,
# because the previous cooldown was earned under different terms.
_TRIGGER_FIELDS = frozenset({"kind", "symbol", "symbols", "target_scope", "direction", "low", "high", "pct", "window_minutes"})
_PRICE_KEYS = ("last_price", "last", "price")
_PREV_CLOSE_KEYS = ("prev_close", "previous_close", "pre_close")
_CHANGE_PCT_KEYS = ("change_pct", "pct_chg", "change_percent")
_HIGH_KEYS = ("high", "highest", "max", "high_price", "highest_price")
_LOW_KEYS = ("low", "lowest", "min", "low_price", "lowest_price")


def _local_time(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(_SHANGHAI)
    return now.replace(tzinfo=_SHANGHAI) if now.tzinfo is None else now.astimezone(_SHANGHAI)


def _number_or_none(raw: Any) -> float | None:
    """Tolerant read for numbers that arrive from quotes or ledger records."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        number = Decimal(text)
    except (InvalidOperation, ValueError):
        return None
    return float(number) if number.is_finite() else None


def _positive_decimal(value: Any, code: str, message: str, *, maximum: int | None = None) -> Decimal:
    if isinstance(value, bool) or value is None or str(value).strip() == "":
        raise LocalSandboxError(code, message)
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        raise LocalSandboxError(code, message) from None
    if not number.is_finite() or number <= 0 or (maximum is not None and number > maximum):
        raise LocalSandboxError(code, message)
    return number


def _optional_price(value: Any, code: str, message: str) -> float | None:
    if value is None or str(value).strip() == "":
        return None
    return float(_positive_decimal(value, code, message))


def _flag(value: Any) -> bool:
    if value is None:
        return True
    if type(value) is not bool:
        raise LocalSandboxError("SANDBOX_ALERT_NOTIFY_INVALID", "推送选项应为布尔值。")
    return value


def _cooldown_seconds(value: Any) -> int:
    if value is None or str(value).strip() == "":
        return DEFAULT_COOLDOWN_SECONDS
    if isinstance(value, bool):
        raise LocalSandboxError("SANDBOX_ALERT_COOLDOWN_INVALID", "冷却时间需在 60 至 3600 秒之间。")
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        raise LocalSandboxError("SANDBOX_ALERT_COOLDOWN_INVALID",
                                "冷却时间需在 60 至 3600 秒之间。") from None
    if not MIN_COOLDOWN_SECONDS <= seconds <= MAX_COOLDOWN_SECONDS:
        raise LocalSandboxError("SANDBOX_ALERT_COOLDOWN_INVALID", "冷却时间需在 60 至 3600 秒之间。")
    return seconds


def _clean_symbol(raw: Any) -> str:
    if raw is None or str(raw).strip() == "":
        return ""
    try:
        return normalize_ashare_symbol(raw)
    except LocalSandboxError:
        raise LocalSandboxError(
            "SANDBOX_ALERT_SYMBOL_INVALID",
            "请填写 600519.SH 形式的 A 股代码，留空表示作用于我的自选股全部。",
        ) from None


def _scope_text(rule: Mapping[str, Any]) -> str:
    symbol = rule.get("symbol") or ""
    if symbol:
        return symbol
    if rule.get("symbols"):
        return "、".join(rule["symbols"])
    scope = rule.get("target_scope") or ("holdings" if rule.get("kind") == "stop_take_hit" else "watchlist")
    return "全部持仓" if scope == "holdings" else "全部自选股"


def _derived_name(rule: Mapping[str, Any]) -> str:
    kind = rule.get("kind")
    if kind == "price_range":
        low, high = rule.get("low"), rule.get("high")
        if low is not None and high is not None:
            text = f"价格区间 ¥{low:.2f} 至 ¥{high:.2f}"
        elif low is not None:
            text = f"跌破 ¥{low:.2f}"
        else:
            text = f"突破 ¥{high:.2f}"
    elif kind == "intraday_pct":
        move = {"rise": "涨幅", "drop": "跌幅"}.get(rule.get("direction"), "涨跌幅")
        text = f"日内{move}达到 {rule.get('pct'):.2f}%"
    elif kind == "short_window_pct":
        move = {"rise": "涨幅", "drop": "跌幅"}.get(rule.get("direction"), "振幅")
        text = f"{int(rule.get('window_minutes') or 0)} 分钟内{move}达到 {rule.get('pct'):.2f}%"
    else:
        text = "触及持仓止损或止盈价"
    return f"{_scope_text(rule)} {text}"[:64]


def _build_rule(payload: Mapping[str, Any], moment: datetime,
                *, existing: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Validate one rule; an update re-runs the same checks on the merged row."""
    base = dict(existing or {})
    source = {**base, **{key: payload[key] for key in _RULE_FIELDS if key in payload}}
    kind = source.get("kind")
    if kind not in ALERT_KINDS:
        raise LocalSandboxError(
            "SANDBOX_ALERT_KIND_INVALID",
            "请选择 price_range、intraday_pct、short_window_pct 或 stop_take_hit 提醒类型。",
        )
    notify_weixin = _flag(source.get("notify_weixin"))
    notify_desktop = _flag(source.get("notify_desktop"))
    cooldown_seconds = _cooldown_seconds(source.get("cooldown_seconds"))
    low = high = pct = window_minutes = None
    if kind == "price_range":
        low = _optional_price(source.get("low"), "SANDBOX_ALERT_RANGE_INVALID",
                              "价格下限需为正数，留空表示只盯突破。")
        high = _optional_price(source.get("high"), "SANDBOX_ALERT_RANGE_INVALID",
                               "价格上限需为正数，留空表示只盯跌破。")
        if low is None and high is None:
            raise LocalSandboxError("SANDBOX_ALERT_RANGE_INVALID", "请至少填写价格下限或上限。")
        if low is not None and high is not None and low >= high:
            raise LocalSandboxError("SANDBOX_ALERT_RANGE_INVALID", "价格下限需低于上限。")
    elif kind == "intraday_pct":
        pct = float(_positive_decimal(source.get("pct"), "SANDBOX_ALERT_PCT_INVALID",
                                      "日内涨跌幅阈值需在 0 至 100 之间。", maximum=100))
    elif kind == "short_window_pct":
        pct = float(_positive_decimal(source.get("pct"), "SANDBOX_ALERT_PCT_INVALID",
                                      "短时振幅阈值需在 0 至 100 之间。", maximum=100))
        window = source.get("window_minutes")
        if isinstance(window, bool) or not isinstance(window, int) or not 1 <= window <= 240:
            raise LocalSandboxError("SANDBOX_ALERT_WINDOW_INVALID", "短时窗口需为 1 至 240 分钟。")
        window_minutes = window
    symbol = _clean_symbol(source.get("symbol"))
    raw_symbols = source.get("symbols") or []
    if not isinstance(raw_symbols, (list, tuple)):
        raise LocalSandboxError("SANDBOX_ALERT_SCOPE_INVALID", "请提供盘中提醒的标的列表。")
    symbols = list(dict.fromkeys(_clean_symbol(item) for item in raw_symbols))
    scope = source.get("target_scope") or ("holdings" if kind == "stop_take_hit" else "watchlist")
    direction = ("both" if low is not None and high is not None else "price_below" if low is not None else "price_above"
                 ) if kind == "price_range" else source.get("direction") or "both"
    if scope not in {"holdings", "watchlist", "explicit"} or (
        kind != "price_range" and direction not in {"rise", "drop", "both"}
    ):
        raise LocalSandboxError("SANDBOX_ALERT_SCOPE_INVALID", "盘中提醒的范围或方向无效。")
    rule: dict[str, Any] = {
        "rule_id": base.get("rule_id") or f"ALERT-{secrets.token_hex(4).upper()}",
        "kind": kind,
        "symbol": symbol,
        "symbols": symbols,
        "target_scope": "explicit" if symbol or symbols else scope,
        "direction": direction,
        "once": _flag(source["once"] if source.get("once") is not None else base.get("once", False)),
        "expires_on": moment.date().isoformat() if payload.get("today_only") else base.get("expires_on"),
        "low": low,
        "high": high,
        "pct": pct,
        "window_minutes": window_minutes,
        "notify_weixin": notify_weixin,
        "notify_desktop": notify_desktop,
        "cooldown_seconds": cooldown_seconds,
        "status": base.get("status") or "ACTIVE",
        "created_at": base.get("created_at") or moment.isoformat(),
        "updated_at": moment.isoformat(),
        "last_trigger_at": base.get("last_trigger_at"),
        "last_triggered_at": dict(base.get("last_triggered_at") or {}),
    }
    name = str(source.get("name") or "").strip() or _derived_name(rule)
    if not 1 <= len(name) <= 64:
        raise LocalSandboxError("SANDBOX_ALERT_NAME_INVALID", "提醒名称需为 1 至 64 字。")
    if contains_sensitive_home_text(name):
        raise LocalSandboxError("SANDBOX_ALERT_SENSITIVE_TEXT", "请移除提醒名称中的密钥、账户等敏感内容。")
    rule["name"] = name
    return rule


def _rules_of(state: dict[str, Any]) -> list[dict[str, Any]]:
    """Live rule list inside the state dict; legacy files may lack the key."""
    rows = state.get("intraday_alerts") or []
    if not isinstance(rows, list):
        rows = []
    state["intraday_alerts"] = rows
    return rows


def _events_of(state: dict[str, Any]) -> list[dict[str, Any]]:
    rows = state.get("intraday_alert_events") or []
    if not isinstance(rows, list):
        rows = []
    state["intraday_alert_events"] = rows
    return rows


def _find_rule(rules: list[dict[str, Any]], rule_id: str) -> dict[str, Any]:
    rule = next((row for row in rules if str(row.get("rule_id") or "").upper() == rule_id), None)
    if rule is None:
        raise LocalSandboxError("SANDBOX_ALERT_NOT_FOUND", "未找到此盘中提醒，请核对提醒编号。")
    return rule


def _save(team_store, state: dict[str, Any]) -> None:
    state["version"] = int(state.get("version", 1)) + 1
    # State-only update: same store lock, same atomic replace as scheduled tasks.
    team_store.dir_path.mkdir(parents=True, exist_ok=True)
    team_store._write_state_unlocked(state)


def _scope_hint(rule: Mapping[str, Any], state: dict[str, Any]) -> str:
    """A symbol-less rule needs targets to exist, or it silently never fires."""
    if rule.get("symbol"):
        return ""
    if rule.get("kind") == "stop_take_hit":
        return "当前持仓若没有该票的止损止盈位，这条提醒不会触发。" if not state.get("positions") else ""
    if state.get("watchlist_items"):
        return ""
    return "当前自选股为空，加入自选股后这条提醒才会开始巡检。"


def _list_summary(rules: list[dict[str, Any]]) -> str:
    if not rules:
        return ("还没有盘中提醒。可以让我盯着价格区间、日内涨跌幅、短时振幅，"
                "或持仓的止损与止盈价。")
    statuses = {"ACTIVE": "启用", "PAUSED": "暂停", "EXPIRED": "已过期"}
    return "\n".join(
        f"{row.get('rule_id')} · {row.get('name') or _derived_name(row)} · "
        f"{statuses.get(row.get('status'), row.get('status'))} · "
        f"冷却 {int(row.get('cooldown_seconds') or DEFAULT_COOLDOWN_SECONDS)} 秒"
        for row in rules
    )


def manage_intraday_alerts(team_store, payload: Mapping[str, Any], *, sandbox_store=None,
                           quote_fetcher=None, now: datetime | None = None, session_id=None) -> dict[str, Any]:
    """Create, list, edit, pause, resume or delete read-only intraday alerts."""
    action = str(payload.get("action") or "list").strip()
    moment = _local_time(now)
    rule_id = str(payload.get("rule_id") or "").strip().upper()
    result: dict[str, Any] = {"ok": True, "kind": "INTRADAY_ALERT", "action": action}
    if action not in {"list", "create", "update", "pause", "resume", "delete"}:
        raise LocalSandboxError("SANDBOX_ALERT_ACTION_INVALID",
                                "支持 list / create / update / pause / resume / delete。")
    with team_store._lock:
        state = team_store._load_unlocked()
        rules = _rules_of(state)
        if action == "list":
            return {**result, "rules": [dict(row) for row in rules],
                    "events": [dict(row) for row in _events_of(state)[-20:]],
                    "summary": _list_summary(rules)}
        if action == "create":
            if len(rules) >= MAX_ALERTS:
                raise LocalSandboxError("SANDBOX_ALERT_LIMIT_REACHED", "最多保留 40 条盘中提醒。")
            rule = _build_rule(payload, moment)
            while any(row.get("rule_id") == rule["rule_id"] for row in rules):
                rule["rule_id"] = f"ALERT-{secrets.token_hex(4).upper()}"
            rules.append(rule)
            state["intraday_alerts"] = rules[-MAX_ALERTS:]
            frequency = ("每只标的只提醒一次。" if rule["once"] else
                         f"触发后 {rule['cooldown_seconds']} 秒内不会重复提醒。")
            summary = f"已创建盘中提醒 {rule['rule_id']} · {rule['name']}。{frequency}"
            if rule["expires_on"]:
                summary += f"仅在 {rule['expires_on']} 盘中有效。"
            if rule["symbols"]:
                summary += "\n绑定标的：" + "、".join(rule["symbols"])
        else:
            rule = _find_rule(rules, rule_id)
            if action == "delete":
                rules.remove(rule)
                state["intraday_alerts"] = rules
                summary = f"已删除盘中提醒 {rule_id}。"
            elif action in {"pause", "resume"}:
                if _alert_expired(rule, moment):
                    rule["status"] = "EXPIRED"
                    summary = f"盘中提醒 {rule_id} 已过期。"
                else:
                    rule["status"] = "PAUSED" if action == "pause" else "ACTIVE"
                    summary = f"已{'暂停' if action == 'pause' else '恢复'}盘中提醒 {rule['rule_id']}。"
                rule["updated_at"] = moment.isoformat()
            else:
                kind = payload.get("kind", rule["kind"])
                if (kind == "price_range" and payload.get("pct") is not None) or (
                    kind != "price_range" and any(payload.get(key) is not None for key in ("low", "high"))
                ):
                    raise LocalSandboxError("SANDBOX_ALERT_KIND_INVALID", "请按原提醒类型填写价格或涨跌幅阈值。")
                edited = _build_rule(payload, moment, existing=rule)
                if any(edited.get(key) != rule.get(key) for key in _TRIGGER_FIELDS):
                    edited["last_trigger_at"] = None
                    edited["last_triggered_at"] = {}
                    if "name" not in payload and rule.get("name") == _derived_name(rule):
                        edited["name"] = _derived_name(edited)
                rule.update(edited)
                summary = f"已更新盘中提醒 {rule['rule_id']} · {rule['name']}。"
            state["intraday_alerts"] = rules
        if session_id:
            focus = state.setdefault("shared_context", {}).setdefault("alert_focus_by_session", {})
            if action == "delete":
                for session in [key for key, value in focus.items() if value == rule_id]:
                    del focus[session]
            else:
                focus[session_id] = rule["rule_id"]
        _save(team_store, state)
    return {**result, "rules": [dict(row) for row in rules], "rule": dict(rule),
            "summary": summary}


def _quote(quote_fetcher: Callable[[str], Mapping[str, Any] | None] | None, symbol: str,
           cache: dict[str, Mapping[str, Any] | None]) -> Mapping[str, Any] | None:
    """Every quote failure is a silent skip: one dead symbol must not break the sweep."""
    if quote_fetcher is None:
        return None
    if symbol not in cache:
        try:
            fetched = quote_fetcher(symbol)
        except Exception:
            fetched = None
        cache[symbol] = fetched if isinstance(fetched, Mapping) else None
    return cache[symbol]


def _first_number(source: Mapping[str, Any], keys: tuple[str, ...]) -> float | None:
    for key in keys:
        number = _number_or_none(source.get(key))
        if number is not None:
            return number
    return None


def _quote_numbers(quote: Mapping[str, Any] | None) -> tuple[float | None, float | None, float | None]:
    if not isinstance(quote, Mapping):
        return None, None, None
    nested = quote.get("quote")
    source = nested if isinstance(nested, Mapping) else quote
    return (_first_number(source, _PRICE_KEYS), _first_number(source, _PREV_CLOSE_KEYS),
            _first_number(source, _CHANGE_PCT_KEYS))


def _alert_packet_evidence(packet, symbol):
    observation = packet.get("quote", packet)
    freshness = packet.get("freshness", {})
    selection = packet.get("source_selection", {})
    if not all(isinstance(row, Mapping) for row in (observation, freshness, selection)):
        return None
    statuses = (freshness.get("freshness_status"), packet.get("freshness_status"), packet.get("observation_status"),
                observation.get("freshness_status"), observation.get("observation_status"))
    if selection.get("state", "READY") != "READY" or any(
        status and status not in ("FRESH", "RECENT_LABEL") for status in statuses
    ) or any(
        row.get("stale") or row.get("status") not in (None, "OK", "READY", "SUCCESS", "FRESH", "RECENT_LABEL")
        or row.get("error") or row.get("ok") is False or row.get("symbol", symbol) != symbol
        for row in (packet, observation)
    ):
        return None
    source = (freshness.get("source") or packet.get("source") or observation.get("source")
              or packet.get("provider") or selection.get("current_source"))
    observed = (freshness.get("observed_at") or packet.get("observed_at") or packet.get("quote_time")
                or observation.get("as_of") or selection.get("data_at"))
    if isinstance(source, str) and source.strip().upper() in {"UNAVAILABLE", "NO_LIVE_QUOTE", "UNVERIFIED", "NONE"}:
        return None
    return {"source": source, "observed_at": observed}


def _fresh_alert_quote(quote, symbol, moment, profile_root, *, require_market_evidence):
    if not quote:
        return None
    evidence = _alert_packet_evidence(quote, symbol)
    if evidence is None:
        return None
    execution = read_execution_quote(quote) if "execution_quote" in quote else None
    if execution is not None:
        if execution_quote_status(execution, symbol=symbol, now=moment,
                                  profile_root=profile_root) != "EXECUTION_QUOTE_AVAILABLE":
            return None
        packet = quote["execution_quote"]
        price = _first_number(packet, _PRICE_KEYS)
        return {"last_price": price, "prev_close": execution.prev_close} if price is not None else None
    price = _quote_numbers(quote)[0]
    if not price or price <= 0:
        return None
    # Direct readers can supply an immediate price without provenance metadata.
    if not require_market_evidence and quote.keys() <= set(_PRICE_KEYS + _PREV_CLOSE_KEYS + _CHANGE_PCT_KEYS):
        return quote
    check = assess_market_freshness(**evidence, now=moment, max_age_seconds=180)
    return quote if check["freshness_status"] == "FRESH" else None


def _window_bars(payload, symbol, moment, window_minutes, *, require_market_evidence):
    from aq_next.sandbox_multi_agent import _market_timestamp

    packet_symbol = None
    day = moment.date().isoformat()
    if isinstance(payload, Mapping):
        packet_symbol = payload.get("symbol")
        if (packet_symbol is not None and packet_symbol != symbol) or payload.get("trade_date", day) != day:
            return []
        evidence = _alert_packet_evidence(payload, symbol)
        if evidence is None:
            return []
        if require_market_evidence or any(evidence.values()):
            if assess_market_freshness(**evidence, now=moment, max_age_seconds=180)["freshness_status"] != "FRESH":
                return []
        payload = next((payload.get(key) for key in ("bars", "items", "minutes")
                        if isinstance(payload.get(key), (list, tuple))), None)
    elif require_market_evidence:
        return []
    bars = []
    previous = None
    start = moment - timedelta(minutes=window_minutes)
    for bar in payload if isinstance(payload, (list, tuple)) else ():
        if (not isinstance(bar, Mapping) or bar.get("symbol", packet_symbol) != symbol
                or bar.get("trade_date", day) != day):
            return []
        stamp = _market_timestamp(bar.get("time") or bar.get("as_of"))
        if stamp is None or stamp.date() != moment.date() or stamp > moment or (previous and stamp <= previous):
            return []
        previous = stamp
        if start <= stamp:
            bars.append(bar)
    return bars


def _window_extremes(bars, direction="both") -> tuple[float, float] | None:
    if direction != "both":
        closes = [_first_number(bar, ("close",)) for bar in bars or () if isinstance(bar, Mapping)]
        closes = [price for price in closes if price and price > 0]
        if len(closes) < 2:
            return None
        first, last = closes[0], closes[-1]
        return (last, first) if direction == "rise" and last > first else (
            (first, last) if direction == "drop" and last < first else None
        )
    highs, lows = [], []
    for bar in bars or ():
        if not isinstance(bar, Mapping):
            continue
        high = _first_number(bar, _HIGH_KEYS)
        low = _first_number(bar, _LOW_KEYS)
        if high is not None:
            highs.append(high)
        if low is not None:
            lows.append(low)
    if not highs or not lows or min(lows) <= 0 or max(highs) < min(lows):
        return None
    return max(highs), min(lows)


def _positions_of(sandbox_store) -> dict[str, Mapping[str, Any]]:
    if sandbox_store is None:
        return {}
    snapshot = sandbox_store.status()
    rows = snapshot.get("positions") if isinstance(snapshot, Mapping) else None
    return {str(row["symbol"]): row for row in rows or ()
            if isinstance(row, Mapping) and row.get("symbol")}


def _targets(rule: Mapping[str, Any], watchlist: list[str],
             positions: Mapping[str, Any]) -> list[str]:
    symbol = rule.get("symbol") or ""
    if symbol:
        return [symbol]
    if rule.get("symbols"):
        return rule["symbols"]
    scope = rule.get("target_scope") or ("holdings" if rule.get("kind") == "stop_take_hit" else "watchlist")
    return sorted(positions) if scope == "holdings" else list(watchlist) if scope == "watchlist" else []


def _label(symbol: str, names: Mapping[str, str], quote: Mapping[str, Any] | None) -> str:
    name = str((quote or {}).get("name") or names.get(symbol) or "").strip()
    return f"{name}({symbol})" if name else symbol


def _evaluate(rule: Mapping[str, Any], symbol: str, *, quote, names, minute_reader,
              held, moment, require_market_evidence) -> tuple[float, str] | None:
    kind = rule.get("kind")
    label = _label(symbol, names, quote)
    if kind == "price_range":
        price = _quote_numbers(quote)[0]
        if price is None:
            return None
        low, high = rule.get("low"), rule.get("high")
        if low is not None and price <= low:
            return price, f"{label} 现价 ¥{price:.2f} 已跌破 ¥{float(low):.2f} 提醒线"
        if high is not None and price >= high:
            return price, f"{label} 现价 ¥{price:.2f} 已突破 ¥{float(high):.2f} 提醒线"
        return None
    if kind == "intraday_pct":
        price, prev_close, change_pct = _quote_numbers(quote)
        if price is None:
            return None
        if prev_close:
            signed = (Decimal(str(price)) - Decimal(str(prev_close))) / Decimal(str(prev_close)) * 100
        elif change_pct is not None:
            signed = Decimal(str(change_pct))
        else:
            return None
        threshold = Decimal(str(rule.get("pct")))
        magnitude = abs(signed)
        direction = rule.get("direction", "both")
        if magnitude < threshold or (direction == "rise" and signed <= 0) or (direction == "drop" and signed >= 0):
            return None
        basis = f"，昨收 ¥{prev_close:.2f}" if prev_close else ""
        return float(round(magnitude, 4)), (
            f"{label} 盘中{'涨' if signed >= 0 else '跌'} {magnitude:.2f}%，"
            f"达到阈值 {float(threshold):.2f}%（现价 ¥{price:.2f}{basis}）")
    if kind == "short_window_pct":
        if minute_reader is None:
            return None
        window_minutes = int(rule.get("window_minutes") or 0)
        try:
            payload = minute_reader(symbol, minutes=window_minutes)
        except Exception:
            return None
        direction = rule.get("direction", "both")
        bars = _window_bars(payload, symbol, moment, window_minutes, require_market_evidence=require_market_evidence)
        extremes = _window_extremes(bars, direction)
        if extremes is None:
            return None
        high, low = extremes
        threshold = Decimal(str(rule.get("pct")))
        basis = high if direction == "drop" else low
        span = (Decimal(str(high)) - Decimal(str(low))) / Decimal(str(basis)) * 100
        if span < threshold:
            return None
        if direction != "both":
            move = "涨幅" if direction == "rise" else "跌幅"
            return float(round(span, 4)), f"{label} 近 {window_minutes} 分钟{move} {span:.2f}%，达到阈值。"
        return float(round(span, 4)), (
            f"{label} 近 {window_minutes} 分钟最高 ¥{high:.2f}、最低 ¥{low:.2f}，"
            f"振幅 {span:.2f}% 达到阈值 {float(threshold):.2f}%")
    if kind == "stop_take_hit":
        current_price = _quote_numbers(quote)[0]
        if held is None or current_price is None or not 0 < current_price < float("inf"):
            return None
        stop = _number_or_none(held.get("stop_loss_price"))
        take = _number_or_none(held.get("take_profit_price"))
        if stop is None and take is None:
            avg_cost = _number_or_none(held.get("avg_cost"))
            sl_pct = _number_or_none(held.get("stop_loss_pct"))
            tp_pct = _number_or_none(held.get("take_profit_pct"))
            if avg_cost and sl_pct:
                stop = round(avg_cost * (1.0 - sl_pct / 100.0), 4)
            if avg_cost and tp_pct:
                take = round(avg_cost * (1.0 + tp_pct / 100.0), 4)
        if stop is None and take is None:
            return None
        if stop is not None and current_price <= stop:
            return current_price, f"{label} 现价 ¥{current_price:.2f} 已触及止损价 ¥{stop:.2f}"
        if take is not None and current_price >= take:
            return current_price, f"{label} 现价 ¥{current_price:.2f} 已触及止盈价 ¥{take:.2f}"
        return None
    return None


def _cooling(rule: Mapping[str, Any], symbol: str, moment: datetime) -> bool:
    if rule.get("expires_on") and moment.date().isoformat() > rule["expires_on"]:
        return True
    stamps = rule.get("last_triggered_at")
    last = stamps.get(symbol) if isinstance(stamps, Mapping) else None
    if last is None and not stamps:
        last = rule.get("last_trigger_at")
    if not last:
        return False
    if rule.get("once"):
        return True
    try:
        last_dt = datetime.fromisoformat(str(last))
    except ValueError:
        return False
    if last_dt.tzinfo is None:
        last_dt = last_dt.replace(tzinfo=_SHANGHAI)
    cooldown = int(rule.get("cooldown_seconds") or DEFAULT_COOLDOWN_SECONDS)
    return moment - last_dt < timedelta(seconds=cooldown)


def _commit(team_store, fires: list[dict[str, Any]], moment: datetime) -> list[dict[str, Any]]:
    observed_at = moment.isoformat()
    committed: list[dict[str, Any]] = []
    with team_store._lock:
        state = team_store._load_unlocked()
        rules = _rules_of(state)
        by_id = {str(row.get("rule_id")): row for row in rules}
        events = _events_of(state)
        for fire in fires:
            rule = by_id.get(fire["rule_id"])
            # Re-checked against fresh state: a parallel sweep may have fired
            # this rule while the quotes were being fetched.
            if rule is None or rule.get("status") != "ACTIVE" or rule.get("updated_at") != fire["rule_updated_at"]:
                continue
            if _cooling(rule, fire["symbol"], moment):
                continue
            summary = fire["summary"]
            if contains_sensitive_home_text(summary):
                summary = "盘中提醒触发（含敏感内容，已隐去）"
            event = {
                "event_id": f"ALERTEVT-{secrets.token_hex(4).upper()}",
                "rule_id": rule["rule_id"],
                "symbol": fire["symbol"],
                "kind": rule["kind"],
                "observed_at": observed_at,
                "trigger_value": fire["value"],
                "summary": summary,
                "notify_weixin": bool(rule.get("notify_weixin", True)),
                "notify_desktop": bool(rule.get("notify_desktop", True)),
            }
            events.append(event)
            rule["last_trigger_at"] = observed_at
            rule["last_triggered_at"] = {**(rule.get("last_triggered_at") or {}),
                                         fire["symbol"]: observed_at}
            committed.append(event)
        if not committed:
            return []
        state["intraday_alert_events"] = events[-MAX_ALERT_EVENTS:]
        _save(team_store, state)
    return committed


def _alert_expired(rule, moment):
    expiry = rule.get("expires_on")
    day = moment.date().isoformat()
    return expiry and (expiry < day or expiry == day and moment.time() > time(15))


def evaluate_intraday_alerts(team_store, *, sandbox_store, quote_fetcher=None,
                             minute_reader=None, now: datetime | None = None, on_expired=None,
                             require_market_evidence=False) -> list[dict[str, Any]]:
    """One read-only sweep of the ACTIVE rules; returns the events it recorded."""
    from aq_next.sandbox_multi_agent import is_ashare_trading_session

    moment = _local_time(now)
    with team_store._lock:
        state = team_store._load_unlocked()
        expired = [row for row in _rules_of(state) if row.get("status") in {"ACTIVE", "PAUSED"}
                   and _alert_expired(row, moment)]
        for row in expired:
            row.update(status="EXPIRED", updated_at=moment.isoformat())
        if expired:
            _save(team_store, state)
        active = [dict(row) for row in _rules_of(state) if row.get("status") == "ACTIVE"]
        watchlist = sorted(state.get("watchlist_items") or {})
        strategies = dict(state.get("symbol_strategies") or {})
        names = {symbol: str(row.get("name") or "")
                 for symbol, row in (state.get("watchlist_items") or {}).items()}
    if expired and on_expired is not None:
        on_expired()
    if not active or not is_ashare_trading_session(moment, profile_root=team_store.profile_root):
        return []
    cache: dict[str, Mapping[str, Any] | None] = {}
    positions: dict[str, Mapping[str, Any]] | None = None
    fires: list[dict[str, Any]] = []
    for rule in active:
        if (rule.get("kind") == "stop_take_hit" or rule.get("target_scope") == "holdings") and positions is None:
            raw_positions = _positions_of(sandbox_store)
            positions = {
                sym: {**(strategies.get(sym) or {}), **row}
                for sym, row in raw_positions.items()
            }
        held_by = positions or {}
        for symbol in _targets(rule, watchlist, held_by):
            if _cooling(rule, symbol, moment):
                continue
            quote = _fresh_alert_quote(_quote(quote_fetcher, symbol, cache), symbol, moment, team_store.profile_root,
                                       require_market_evidence=require_market_evidence)
            if quote is None:
                continue
            hit = _evaluate(rule, symbol, quote=quote,
                            names=names, minute_reader=minute_reader, held=held_by.get(symbol), moment=moment,
                            require_market_evidence=require_market_evidence)
            if hit is None:
                continue
            fires.append({"rule_id": rule["rule_id"], "symbol": symbol, "kind": rule["kind"],
                          "rule_updated_at": rule.get("updated_at"),
                          "value": hit[0], "summary": hit[1]})
    if not fires:
        return []
    return _commit(team_store, fires, moment)
