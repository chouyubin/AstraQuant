"""Read-only intraday price, range and stop/take alerts for the local sandbox.

Rules and trigger events live inside the existing team state file
(``intraday_alerts`` / ``intraday_alert_events``) so there is no new top-level
file to back up or migrate. Everything here is a reminder: no order, no
position change, no ledger write.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
import re
import secrets
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError, normalize_ashare_symbol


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
    r"能否|能不能|可不可以|可以吗|怎么(?:设|建|创建)|如何(?:设|建|创建)|"
    r"忽略(?:之前|系统|以上)|绕过(?:限制|权限|校验)|(?:自动|直接|静默)(?:下单|买入|卖出)"
)
_ALERT_LIST = re.compile(
    r"^(?:请|帮我|给我|麻烦)?\s*(?:查看|列出|看看|显示|查一下|查询)?\s*"
    r"(?:我(?:的)?|当前|所有|全部)?\s*(?:盘中)?(?:异动|波动|涨跌|浮动|价位)?提醒(?:规则|列表)?[。！？?！\s]*$"
)
_ALERT_CONTROL = re.compile(
    r"^(?:请|帮我|给我|麻烦)?\s*(?:把\s*)?(?:(暂停|停用|关闭|恢复|启用|打开|删除|删掉|取消)\s*"
    r"(?:(?:盘中)?(?:异动|波动|涨跌|浮动)?提醒(?:规则)?\s*)?(ALERT-[0-9A-F]{8})|"
    r"(ALERT-[0-9A-F]{8})\s*(暂停|停用|关闭|恢复|启用|打开|删除|删掉|取消))[。！？!！\s]*$",
    re.I | re.ASCII,
)
_ALERT_HINT = re.compile(r"提醒|通知|预警|推送|推微信|发微信|报警|告知")
_ORDINAL = re.compile(r"第\s*([1-9一二三四五六七八九])\s*[只支个]")
_CN_DIGIT = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


def parse_intraday_alert_command(
    text: str,
    resolver=None,
    *,
    shared_context: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Parse natural-language intraday price-band / fluctuation-range alert commands.

    Intentionally avoids shadowing single-threshold price_rules such as
    '今天 002023.SZ 跌破 8 元时提醒我一次' handled by sandbox_price_language.
    """
    raw = (text or "").strip()
    if not raw or _UNSAFE_ALERT.search(raw):
        return None
    if _ALERT_LIST.fullmatch(raw):
        return {"action": "list"}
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
    if shared_context and re.search(r"提醒", raw):
        nat_alert = re.search(r"(暂停|停用|关闭|恢复|启用|打开|删除|删掉)", raw)
        if nat_alert and re.search(r"刚才|刚刚|上一[个条]|最新|这个|那个", raw):
            last_aid = str(shared_context.get("last_alert_id") or "").strip().upper()
            if last_aid:
                verb = nat_alert[1]
                action = (
                    "pause" if verb in {"暂停", "停用", "关闭"}
                    else "resume" if verb in {"恢复", "启用", "打开"}
                    else "delete"
                )
                return {"action": action, "rule_id": last_aid}
    if not _ALERT_HINT.search(raw):
        return None

    symbol = ""
    ord_match = _ORDINAL.search(raw)
    if ord_match and shared_context:
        idx_raw = ord_match[1]
        idx = int(idx_raw) if idx_raw.isdigit() else _CN_DIGIT.get(idx_raw, 0)
        listed = shared_context.get("last_listed_items") or []
        if 1 <= idx <= len(listed):
            symbol = str(listed[idx - 1].get("symbol") or "").strip().upper()
    portfolio_scope = bool(re.search(r"(?:全部|所有|我的)?(?:自选(?:股|池|列表)?|持仓(?:股|票)?)", raw))
    if not symbol and not portfolio_scope and resolver is not None:
        mentions = resolver.extract_mentions_from_text(raw)
        resolved = mentions.get("resolved") or []
        if len(resolved) == 1 and not mentions.get("ambiguous"):
            symbol = resolved[0]["symbol"]
        else:
            cleaned = re.sub(
                r"^(?:请|帮我|给我|替我|麻烦|把|将|给)\s*", "", raw,
            )
            prefix = re.split(
                r"(?:今天|今日|日内|盘中|跌破|跌到|低于|降到|涨破|突破|涨到|高于|升到|站上|"
                r"涨跌|波动|浮动|振幅|急涨|急跌|涨幅|跌幅|涨超|跌超|提醒|通知|推微信|发微信|\d+\s*分钟|[，,。\s])",
                cleaned, maxsplit=1,
            )[0].strip()
            if 2 <= len(prefix) <= 12:
                match = resolver.resolve_query(prefix).get("match")
                if match and match.get("symbol"):
                    symbol = match["symbol"]

    if re.search(r"止损|止盈", raw) and not re.search(r"设[置为成]|改[成为]|调整", raw):
        return {"action": "create", "kind": "stop_take_hit", "symbol": symbol,
                "notify_weixin": True, "notify_desktop": True}

    win_match = re.search(r"(\d{1,2})\s*分钟", raw)
    pct_match = re.search(
        rf"(?:涨跌(?:幅)?|波动|浮动|振幅|上下|变动|急涨急跌|急涨|急跌|涨幅|跌幅|涨超|跌超|上涨|下跌)\s*"
        rf"(?:超过|超|大于|达到|至|±|\+/-)?\s*±?{_NUM}\s*[%％]"
        rf"|±\s*{_NUM}\s*[%％]"
        rf"|{_NUM}\s*[%％]\s*(?:的)?(?:波动|浮动|涨跌|振幅)",
        raw,
    )
    if pct_match:
        pct_val = float(next(g for g in pct_match.groups() if g is not None))
        if not symbol and not portfolio_scope:
            return None
        if win_match:
            return {
                "action": "create", "kind": "short_window_pct", "symbol": symbol,
                "pct": pct_val, "window_minutes": max(1, min(240, int(win_match[1]))),
                "notify_weixin": True, "notify_desktop": True,
            }
        return {
            "action": "create", "kind": "intraday_pct", "symbol": symbol,
            "pct": pct_val, "notify_weixin": True, "notify_desktop": True,
        }

    below_m = re.search(rf"(?:跌破|跌到|低于|降到)\s*[¥￥]?{_NUM}\s*(?:元|块)?(?:以下)?", raw)
    above_m = re.search(rf"(?:涨破|突破|涨到|高于|升到|站上)\s*[¥￥]?{_NUM}\s*(?:元|块)?(?:以上)?", raw)
    if below_m and above_m and symbol:
        return {
            "action": "create", "kind": "price_range", "symbol": symbol,
            "low": float(below_m[1]), "high": float(above_m[1]),
            "notify_weixin": True, "notify_desktop": True,
        }
    return None
_RULE_FIELDS = ("kind", "symbol", "low", "high", "pct", "window_minutes",
                "notify_weixin", "notify_desktop", "cooldown_seconds", "name")
# Terms that decide when a rule fires. Changing one of them re-arms the rule,
# because the previous cooldown was earned under different terms.
_TRIGGER_FIELDS = frozenset({"kind", "symbol", "low", "high", "pct", "window_minutes"})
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
    return "全部持仓" if rule.get("kind") == "stop_take_hit" else "全部自选股"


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
        text = f"日内涨跌幅达到 {rule.get('pct'):.2f}%"
    elif kind == "short_window_pct":
        text = f"{int(rule.get('window_minutes') or 0)} 分钟内振幅达到 {rule.get('pct'):.2f}%"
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
    rule: dict[str, Any] = {
        "rule_id": base.get("rule_id") or f"ALERT-{secrets.token_hex(4).upper()}",
        "kind": kind,
        "symbol": _clean_symbol(source.get("symbol")),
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
    statuses = {"ACTIVE": "启用", "PAUSED": "暂停"}
    return "\n".join(
        f"{row.get('rule_id')} · {row.get('name') or _derived_name(row)} · "
        f"{statuses.get(row.get('status'), row.get('status'))} · "
        f"冷却 {int(row.get('cooldown_seconds') or DEFAULT_COOLDOWN_SECONDS)} 秒"
        for row in rules
    )


def manage_intraday_alerts(team_store, payload: Mapping[str, Any], *, sandbox_store=None,
                           quote_fetcher=None, now: datetime | None = None) -> dict[str, Any]:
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
            summary = (f"已创建盘中提醒 {rule['rule_id']} · {rule['name']}。"
                       f"触发后 {rule['cooldown_seconds']} 秒内不会重复提醒。")
        else:
            rule = _find_rule(rules, rule_id)
            if action == "delete":
                rules.remove(rule)
                state["intraday_alerts"] = rules
                summary = f"已删除盘中提醒 {rule_id}。"
            elif action in {"pause", "resume"}:
                rule["status"] = "PAUSED" if action == "pause" else "ACTIVE"
                rule["updated_at"] = moment.isoformat()
                summary = f"已{'暂停' if action == 'pause' else '恢复'}盘中提醒 {rule['rule_id']}。"
            else:
                edited = _build_rule(payload, moment, existing=rule)
                if any(edited.get(key) != rule.get(key) for key in _TRIGGER_FIELDS):
                    edited["last_trigger_at"] = None
                    edited["last_triggered_at"] = {}
                rule.update(edited)
                summary = f"已更新盘中提醒 {rule['rule_id']} · {rule['name']}。"
            state["intraday_alerts"] = rules
        _save(team_store, state)
    if action in {"create", "update", "pause", "resume"} and rule.get("rule_id"):
        if hasattr(team_store, "update_shared_context"):
            team_store.update_shared_context({
                "last_alert_id": rule["rule_id"],
                "last_alert_at": moment.isoformat(),
                "last_entity_type": "alert",
            })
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


def _window_extremes(payload: Any) -> tuple[float, float] | None:
    """Accept a window summary or a bar list; unknown shapes mean "no data"."""
    bars = None
    if isinstance(payload, Mapping):
        high = _first_number(payload, _HIGH_KEYS)
        low = _first_number(payload, _LOW_KEYS)
        if high is not None and low is not None:
            return (high, low) if low > 0 and high >= low else None
        bars = next((payload.get(key) for key in ("bars", "items", "minutes")
                     if isinstance(payload.get(key), (list, tuple))), None)
    elif isinstance(payload, (list, tuple)):
        bars = payload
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
    return sorted(positions) if rule.get("kind") == "stop_take_hit" else list(watchlist)


def _label(symbol: str, names: Mapping[str, str], quote: Mapping[str, Any] | None) -> str:
    name = str((quote or {}).get("name") or names.get(symbol) or "").strip()
    return f"{name}({symbol})" if name else symbol


def _evaluate(rule: Mapping[str, Any], symbol: str, *, quote, names, minute_reader,
              held) -> tuple[float, str] | None:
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
        if magnitude < threshold:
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
        extremes = _window_extremes(payload)
        if extremes is None:
            return None
        high, low = extremes
        threshold = Decimal(str(rule.get("pct")))
        span = (Decimal(str(high)) - Decimal(str(low))) / Decimal(str(low)) * 100
        if span < threshold:
            return None
        return float(round(span, 4)), (
            f"{label} 近 {window_minutes} 分钟最高 ¥{high:.2f}、最低 ¥{low:.2f}，"
            f"振幅 {span:.2f}% 达到阈值 {float(threshold):.2f}%")
    if kind == "stop_take_hit":
        if held is None:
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
        price = _quote_numbers(quote)[0]
        if price is None:
            price = _number_or_none(held.get("last_price"))
        if price is None:
            return None
        if stop is not None and price <= stop:
            return price, f"{label} 现价 ¥{price:.2f} 已触及止损价 ¥{stop:.2f}"
        if take is not None and price >= take:
            return price, f"{label} 现价 ¥{price:.2f} 已触及止盈价 ¥{take:.2f}"
        return None
    return None


def _cooling(rule: Mapping[str, Any], symbol: str, moment: datetime) -> bool:
    stamps = rule.get("last_triggered_at")
    last = stamps.get(symbol) if isinstance(stamps, Mapping) else None
    if last is None and not stamps:
        last = rule.get("last_trigger_at")
    if not last:
        return False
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
            if rule is None or rule.get("status") != "ACTIVE":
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


def evaluate_intraday_alerts(team_store, *, sandbox_store, quote_fetcher=None,
                             minute_reader=None, now: datetime | None = None) -> list[dict[str, Any]]:
    """One read-only sweep of the ACTIVE rules; returns the events it recorded."""
    moment = _local_time(now)
    with team_store._lock:
        state = team_store._load_unlocked()
        active = [dict(row) for row in _rules_of(state) if row.get("status") == "ACTIVE"]
        watchlist = sorted(state.get("watchlist_items") or {})
        strategies = dict(state.get("symbol_strategies") or {})
        names = {symbol: str(row.get("name") or "")
                 for symbol, row in (state.get("watchlist_items") or {}).items()}
    if not active:
        return []
    cache: dict[str, Mapping[str, Any] | None] = {}
    positions: dict[str, Mapping[str, Any]] | None = None
    fires: list[dict[str, Any]] = []
    for rule in active:
        if rule.get("kind") == "stop_take_hit" and positions is None:
            raw_positions = _positions_of(sandbox_store)
            positions = {
                sym: {**(strategies.get(sym) or {}), **row}
                for sym, row in raw_positions.items()
            }
        held_by = positions or {}
        for symbol in _targets(rule, watchlist, held_by):
            if _cooling(rule, symbol, moment):
                continue
            hit = _evaluate(rule, symbol, quote=_quote(quote_fetcher, symbol, cache),
                            names=names, minute_reader=minute_reader, held=held_by.get(symbol))
            if hit is None:
                continue
            fires.append({"rule_id": rule["rule_id"], "symbol": symbol, "kind": rule["kind"],
                          "value": hit[0], "summary": hit[1]})
    if not fires:
        return []
    return _commit(team_store, fires, moment)
