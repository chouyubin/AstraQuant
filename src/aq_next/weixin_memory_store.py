"""Explicit durable Weixin preferences and read-only scoped research recall."""
from collections.abc import Mapping
from datetime import datetime, timezone
import re

from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.sandbox_tool_middleware import canonical_research_symbol

_BOARDS = {"科创板": "STAR", "创业板": "CHINEXT", "北交所": "BSE", "ST": "ST", "*ST": "ST"}
_STYLE = {"简洁", "均衡", "详细"}
_LOCKED_FACT = re.compile(
    r"(?:余额|账户|可用资金|净资产|持仓|持股|股价|现价|成交价|报价|成本|收益|盈亏|市值)[^。]{0,36}(?:[0-9]|[¥￥])"
    r"|[¥￥]\s*[0-9]"
)
_RECORD_CAP = 50
_ACTIVE_CAP = 12


def reject_durable_fact(value):
    return bool(contains_sensitive_home_text(value) or _LOCKED_FACT.search(value))


def _parse_rule(value):
    if reject_durable_fact(value):
        return None
    style = re.fullmatch(r"(?:(?:以后|今后)?用|回答(?:方式)?[:：]?)?\s*(简洁|均衡|详细)(?:回答|回复)?", value)
    if style and style[1] in _STYLE:
        return "answer_style", f"回答偏好：{style[1]}"
    match = re.fullmatch(r"(?:以后|今后)?\s*(?:排除|避开|不要选|不选|不碰|不买)\s*(.+)", value)
    if not match:
        return None
    subject = match[1].strip().upper()
    if subject in _BOARDS:
        label = "ST" if subject in {"ST", "*ST"} else subject
        return f"exclude:{_BOARDS[subject]}", f"选股排除 {label}"
    if symbol := canonical_research_symbol(subject):
        return f"exclude:{symbol}", f"选股排除 {symbol}"
    return None


def _active(rows):
    return [row for row in rows if isinstance(row, Mapping) and row.get("status") == "ACTIVE"][-_ACTIVE_CAP:]


def handle_memory_command(team, message):
    """Return None for ordinary chat. Run only on authenticated inbound messages."""
    text = message.strip().strip("。")
    remember = re.fullmatch(r"(?:请|帮我)?记住\s*[：:,，]\s*(.{1,160})", text)
    forget = re.fullmatch(r"忘掉\s+(.{1,80})", text)
    if not (remember or forget or text == "/memory"):
        if re.match(r"(?:请|帮我)?记住\s*[：:,，]|忘掉\s", text):
            return "只支持明确的排除规则和回答偏好。用法：记住：避开科创板；忘掉 M0001。"
        return None
    with team._lock:
        state = team._load_unlocked()
        rows = state["weixin_memory"]
        active = _active(rows)
        if text == "/memory":
            return ("长期偏好（不含持仓、资金及股价）：\n" +
                    "\n".join(f"{row['id']} · {row['text']}" for row in active)) if active else "还没有保存微信长期偏好。"
        now = datetime.now(timezone.utc).isoformat()
        if remember:
            if reject_durable_fact(remember[1]):
                return "未保存：长期偏好不能记录持仓、资金、报价或凭据。请以当前账本为准。"
            rule = _parse_rule(remember[1])
            if rule is None:
                return "未保存。可用示例：记住：避开科创板；记住：排除 002023.SZ；记住：简洁回答。"
            key, label = rule
            prior = next((row for row in reversed(active) if row["key"] == key), None)
            if prior and prior["text"] == label:
                return f"已保存 {prior['id']}：{label}。"
            if not prior and len(active) >= _ACTIVE_CAP:
                return "长期偏好已满 12 条，请先用 /memory 查看并忘掉不用的条目。"
            if prior:
                prior.update(status="SUPERSEDED", ended_at=now)
            number = int(state.get("weixin_memory_seq", 0)) + 1
            state["weixin_memory_seq"] = number
            row = {"id": f"M{number:04d}", "key": key, "text": label, "status": "ACTIVE", "added_at": now}
            rows.append(row)
            reply = f"已保存 {row['id']}：{label}。"
        else:
            term = forget[1].strip().casefold()
            targets = [row for row in active if term == row["id"].casefold() or term in row["text"].casefold()]
            if len(targets) != 1:
                return "未修改记忆。没有唯一匹配，请用 /memory 查看后按编号忘掉。"
            targets[0].update(status="FORGOTTEN", ended_at=now)
            reply = f"已忘掉 {targets[0]['id']}，不会再用于研究。"
        state["weixin_memory"] = [row for row in rows if row["status"] != "ACTIVE"][-_RECORD_CAP:] + _active(rows)
        state["version"] += 1
        team._save_unlocked(state)
        return reply


def active_memory(team):
    with team._lock:
        rows = _active(team._load_unlocked()["weixin_memory"])
    return [row["text"] for row in rows if not reject_durable_fact(row["text"])]


def recall_research_refs(runs, message, *, thread=None):
    """Latest three structured references per explicit symbol/day; never a price or order."""
    symbols = {s for raw in re.findall(r"(?<![0-9])[0-9]{6}(?:\.(?:SH|SZ|BJ))?(?![0-9])", message)
               if (s := canonical_research_symbol(raw))}
    if not symbols:
        return []
    result, seen = [], set()
    for row in reversed(runs):
        if row.get("weixin_delivery_thread") and row["weixin_delivery_thread"] != thread:
            continue
        day, rid = row.get("day"), row.get("run_id")
        if (row.get("status") != "COMPLETED" or not isinstance(day, str) or not isinstance(rid, str)
                or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", day) or not re.fullmatch(r"[A-F0-9]{16}", rid)):
            continue
        recorded = set(row.get("verified_symbols") or ())
        for symbol in sorted(symbols & recorded):
            key = (symbol, day)
            if key not in seen:
                seen.add(key)
                result.append({"text": f"只读档案：{symbol} {day} #{rid}。不是当前行情或持仓。"})
                if len(result) == 3:
                    return result
    return result
