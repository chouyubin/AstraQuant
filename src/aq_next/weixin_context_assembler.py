"""Weixin-specific five-layer context and offline transport ceiling."""
from collections.abc import Mapping
import json
import re

from aq_next.weixin_context_compactor import clip, estimate, read_structured_summary, safe_history_text

MAX_PROMPT = 8000
L1_SYSTEM = 1800
_LAYER = {"ledger": 600, "preferences": 800, "summary": 1200, "recent": 2000}
_TOOL_MARK = re.compile(r"^工具\s+[a-z0-9_]+\s+返回的数据：")


def render(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def _slice(rows, budget):
    result = []
    for item in rows:
        if estimate(render(result + [item])) > budget:
            break
        result.append(item)
    return result


def assemble_weixin_context(thread, ledger, *, goal):
    """Live facts originate only from the current authorized ledger projection."""
    def row_text(rows, field, *, max_len, by_symbol=False, newest=False):
        rows = list(rows or ())
        symbols = set(re.findall(r"[0-9]{6}(?:\.(?:SH|SZ|BJ))?", goal))
        if newest:
            rows = list(reversed(rows))
        if by_symbol and symbols:
            rows.sort(key=lambda row: 0 if isinstance(row, Mapping) and any(s in str(row.get(field)) for s in symbols) else 1)
        projected = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            value = row.get(field)
            if field == "value" and isinstance(value, (list, dict)):
                value = render(value)
            text = clip(safe_history_text(value), max_len)
            if text:
                projected.append(text)
        return projected

    ledger = ledger if isinstance(ledger, Mapping) else {}
    known = {key: ledger[key] for key in ("sandbox_day", "status", "open_order_count", "cash", "equity")
             if key in ledger and isinstance(ledger[key], (str, int))}
    positions = []
    for row in ledger.get("positions") or ():
        if isinstance(row, str):
            positions.append(row)
        elif isinstance(row, Mapping):
            positions.append({key: row[key] for key in ("symbol", "quantity") if isinstance(row.get(key), (str, int))})
    known["positions"] = _slice(positions, max(0, _LAYER["ledger"] - estimate(render(known)) - 20))
    known["redacted"] = ledger.get("account_values_redacted") is True
    if estimate(render(known)) > _LAYER["ledger"]:
        known = {"note": "账本投影过长，请用只读账本工具核对。"}
    preferences = row_text(thread.get("discipline"), "value", max_len=180)
    preferences += row_text(thread.get("preferences"), "value", max_len=90)
    preferences += row_text(thread.get("knowledge"), "text", max_len=140, by_symbol=True)
    summary = read_structured_summary(thread.get("summary"))
    topics = [clip(safe_history_text(v), 140) for v in summary.get("topics", ()) if isinstance(v, str)]
    recent = row_text(thread.get("messages"), "content", max_len=220, newest=True)[:16]
    return {"ledger_current_only": known, "preferences": _slice(preferences, _LAYER["preferences"]),
            "historical_topics_not_facts": _slice(topics, _LAYER["summary"]),
            "recent_not_facts": list(reversed(_slice(recent, _LAYER["recent"])))}


def prompt_size(messages, schemas=None):
    return sum(12 + estimate(render(message)) for message in messages) + (estimate(render(schemas)) if schemas else 0)


def limit_tool_schemas(system, schemas):
    result = []
    for schema in schemas:
        fn = schema["function"]
        shortened = {**schema, "function": {**fn, "description": clip(fn["description"], 82)}}
        if estimate(render(result + [shortened])) <= L1_SYSTEM - estimate(system) - 20:
            result.append(shortened)
    return result


def _receipt(content, mark=None):
    body = content[mark.end():] if mark else content
    try:
        value = json.loads(body)
    except (TypeError, ValueError):
        value = {}
    if not isinstance(value, Mapping):
        value = {}
    small = {key: clip(str(value[key]), 60) for key in ("source", "code") if value.get(key)}
    if "ok" in value:
        small["ok"] = bool(value["ok"])
    return (mark[0] if mark else "") + render({"history_compacted": True, **small})


def prune_historical_tool_payloads(messages):
    positions = []
    for index, message in enumerate(messages):
        content = message.get("content")
        if isinstance(content, str) and (message.get("role") == "tool" or _TOOL_MARK.match(content)):
            positions.append(index)
    if not positions:
        return list(messages)
    compact = list(messages)
    latest = positions[-1]
    # Adjacent native tool messages are a single current batch, not historical tool calls.
    if messages[latest].get("role") == "tool":
        while latest > 0 and messages[latest - 1].get("role") == "tool":
            latest -= 1
    for index in positions:
        if index < latest:
            content = messages[index]["content"]
            compact[index] = {**messages[index], "content": _receipt(content, _TOOL_MARK.match(content))}
    return compact


def bounded_messages(messages, schemas=None):
    projected = prune_historical_tool_payloads(messages)
    if prompt_size(projected, schemas) <= MAX_PROMPT:
        return projected
    # Drop context summaries before sacrificing fresh evidence or the user's verbatim request.
    projected = [row for row in projected if not (row.get("role") == "user" and
                 str(row.get("content", "")).startswith("以下脱敏历史仅供参考"))]
    if prompt_size(projected, schemas) <= MAX_PROMPT:
        return projected
    return None
