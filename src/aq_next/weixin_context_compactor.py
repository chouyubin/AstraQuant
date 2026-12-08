"""Bounded structured history for the account-owned conversation store."""
from collections.abc import Mapping
from datetime import datetime, timedelta
import json
import re
from zoneinfo import ZoneInfo

from aq_next.home_conversation import contains_sensitive_home_text

_CN = ZoneInfo("Asia/Shanghai")
_DYNAMIC = re.compile(r"(?:持仓|可用资金|余额|现价|股价|成交价|买入价|账户净值|权益|盈亏|头寸|市值|买入|卖出|加仓|减仓)"
                      r"[^\n。]{0,40}(?:[0-9]+\s*(?:股|手|元|%|万)|[¥￥]\s*[0-9])")
_RAW_TOOL = re.compile(r"(?i)\b(?:tool_calls|execution_quote|order_book|market_snapshot|bars|ohlcv)\b.{0,25}[\[{:]")


def safe_history_text(value):
    from aq_next.sandbox_session_dispatcher import _redact_account_disclosures

    if not isinstance(value, str) or contains_sensitive_home_text(value):
        return ""
    if _RAW_TOOL.search(value):
        return "历史工具回执：原始载荷已省略。"
    lines = []
    for part in re.split(r"\n|(?<=。)", value):
        if not _DYNAMIC.search(part):
            projected = _redact_account_disclosures(part.strip())
            if projected:
                lines.append(projected)
    return " ".join(lines)


def estimate(value):
    """Conservative offline envelope; the provider keeps its independent exact checks."""
    return len(str(value).encode("utf-8"))


def clip(value, budget):
    if budget < 1:
        return ""
    return value.encode("utf-8")[:budget].decode("utf-8", errors="ignore").strip()


def read_structured_summary(record):
    if not isinstance(record, Mapping):
        return {}
    summary = record.get("summary")
    if not isinstance(summary, str):
        return {}
    try:
        value = json.loads(summary)
    except ValueError:
        return {}
    return value if isinstance(value, dict) and value.get("kind") == "weixin-rolling/1" else {}


def _time(value):
    try:
        point = datetime.fromisoformat(value)
        return point if point.tzinfo else None
    except (TypeError, ValueError):
        return None


def should_compact(messages, summary, now, *, reset=False):
    if not messages:
        return False
    if reset or len(messages) >= 20 or sum(estimate(safe_history_text(row.get("content"))) for row in messages) >= 2000:
        return True
    last = _time(messages[-1].get("created_at")) or _time((summary or {}).get("updated_at"))
    if last is None:
        return False
    now, last = now.astimezone(_CN), last.astimezone(_CN)
    # Date boundary at 08:30 China time, independent of the host timezone.
    rollover = timedelta(hours=8, minutes=30)
    return now - last >= timedelta(hours=4) or (now - rollover).date() > (last - rollover).date()


def compact_thread_memory(store, *, account, thread, memory, command, now, reset=False):
    messages = [row for row in memory["items"] if command is None or row.get("request_id") != command]
    prior = memory.get("summary")
    if not should_compact(messages, prior, now, reset=reset):
        return {**memory, "items": messages[-16:]}
    keep = 0 if reset else (6 if len(messages) > 6 else 0)
    older = messages[:-keep] if keep else messages
    existing = read_structured_summary(prior)
    topics = list(existing.get("topics", ()))[-3:] if not reset else []
    if not reset:
        for row in older:
            # Retain what the user was exploring, not model claims or order state.
            if row.get("sender_type") != "USER":
                continue
            safe = safe_history_text(row.get("content"))
            if safe and not re.search(r"确认|密码|重置|下单|委托|买入|卖出|持仓|余额|现金|仓位", safe):
                topics.append(clip(safe, 110))
    body = json.dumps({"kind": "weixin-rolling/1", "topics": list(dict.fromkeys(topics))[-6:]},
                      ensure_ascii=False, separators=(",", ":"))
    try:
        saved = store.save_home_thread_summary(account_id=account, thread_id=thread, summary=body,
                                               through_message_id=older[-1]["message_id"],
                                               expected_revision=prior["revision"] if prior else 0)
    except (OSError, ValueError):
        return {**memory, "items": messages[-8:]}
    return {"summary": saved, "items": messages[-keep:] if keep else []}
