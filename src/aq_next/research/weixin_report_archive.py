"""Account-owned read-only report archive shared by desktop and Weixin."""
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import re

from aq_next.weixin_delivery import safe_weixin_run_text

KEEP_DAYS = 30
MAX_REPORTS = 150
_RUN = re.compile(r"[A-F0-9]{16}\Z")
_OBSERVATION = re.compile(
    r"(\d{6}\.(?:SH|SZ|BJ)) (最新参考价|参考价|收盘价) ([\d.]+) 元（([^，]+)，([^）]+)）\Z"
)
_SCREEN = re.compile(
    r"\d+\. .*（(\d{6}\.(?:SH|SZ|BJ))）\s*· 参考价 ([\d.]+) 元 · 量价时点 ([^ ]+) · (.+)\Z"
)
_SOURCE = re.compile(r"[\w .:@/-]{1,80}\Z")
_LABEL = re.compile(r"[a-z_][a-z0-9_]{1,63}\Z", re.ASCII)


def _date(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.utcoffset() is not None else None
    except (TypeError, ValueError):
        return None


def _recent(rows, now):
    if not isinstance(rows, list):
        return []
    since = now - timedelta(days=KEEP_DAYS)
    return [row for row in rows if isinstance(row, dict)
            and (stamp := _date(row.get("archived_at"))) is not None and since <= stamp <= now + timedelta(minutes=1)]


def _report_facts(run, summary):
    prices = run.get("verified_prices")
    observations = []
    for line in summary.splitlines() if isinstance(prices, Mapping) else ():
        if match := _OBSERVATION.fullmatch(line):
            symbol, label, value, source, observed_at = match.groups()
        elif match := _SCREEN.fullmatch(line):
            symbol, value, observed_at, source = match.groups()
            label = "参考价"
        else:
            continue
        if not (symbol in prices and _SOURCE.fullmatch(source) and safe_weixin_run_text(source, None)
                and _date(observed_at) is not None):
            continue
        try:
            if Decimal(value).quantize(Decimal("0.01")) != Decimal(prices[symbol]):
                continue
        except (InvalidOperation, TypeError, ValueError):
            continue
        record = {"symbol": symbol, "field": label, "value": value, "observed_at": observed_at, "source": source}
        if record not in observations:
            observations.append(record)
        if len(observations) >= 15:
            break
    evidence = []
    for row in (run.get("tool_trace") or ())[:24]:
        tool = row.get("tool") if isinstance(row, Mapping) else None
        if isinstance(tool, str) and _LABEL.fullmatch(tool) and type(row.get("ok")) is bool:
            evidence.append({"tool": tool, "ok": row["ok"]})
    return {"executed_at": run["executed_at"] if _date(run.get("executed_at")) else None,
            "scheduled_at": run["scheduled_at"] if _date(run.get("scheduled_at")) else None,
            "origin_mode": run.get("origin_mode") if run.get("origin_mode") in
                           {"scheduled", "ad_hoc", "run_now", "catch_up"} else None,
            "observations": observations, "evidence": evidence}


def retain_read_only_report(state, run, *, research_only, now):
    """Append in the original scheduler transaction; no second history store."""
    run_id = run.get("run_id")
    if not (research_only and run.get("status") == "COMPLETED" and isinstance(run_id, str)
            and _RUN.fullmatch(run_id)):
        return
    summary = safe_weixin_run_text(run.get("summary"), None)
    if not summary:
        return
    prior = _recent(state.get("weixin_report_archive"), now)
    if any(item.get("run_id") == run_id for item in prior):
        return
    prior.append({
        "run_id": run_id, "summary": summary[:16000], "archived_at": now.isoformat(),
        "weixin_delivery_thread": run.get("weixin_delivery_thread"),
        "scheduled": run.get("origin_mode") == "scheduled" and run.get("notify_weixin") is True,
        "facts": _report_facts(run, summary),
    })
    state["weixin_report_archive"] = prior[-MAX_REPORTS:]


def _lookup(team_store, run_id, *, thread=None, desktop=False, now=None):
    if not isinstance(run_id, str) or not _RUN.fullmatch(run_id):
        return "INVALID_RUN_ID", None
    now = now or datetime.now(timezone.utc)
    with team_store._lock:
        state = team_store._load_unlocked()
        for row in reversed(state.get("weixin_report_archive", ())):
            if row.get("run_id") != run_id:
                continue
            bound = row.get("weixin_delivery_thread")
            allowed = desktop or bool(thread and (bound == thread if bound else row.get("scheduled") is True))
            if not allowed:
                return "NOT_FOUND", None
            stamp = _date(row.get("archived_at"))
            if stamp and stamp < now - timedelta(days=KEEP_DAYS):
                return "EXPIRED", None
            if stamp is None or stamp > now + timedelta(minutes=1):
                return "NOT_FOUND", None
            summary = safe_weixin_run_text(row.get("summary"), None)
            if not summary:
                return "NOT_FOUND", None
            return "FOUND", {"summary": summary, "archived_at": row["archived_at"],
                             **(row.get("facts") or _report_facts(row, summary))}
        # Older versions kept only a bounded operational cache.
        for row in reversed(state["scheduled_task_runs"]):
            if row.get("run_id") != run_id or row.get("status") != "COMPLETED":
                continue
            tier = row.get("tier_outcome")
            if not isinstance(tier, Mapping) or tier.get("tier") != "research_only":
                return "NOT_FOUND", None
            bound = row.get("weixin_delivery_thread")
            allowed = desktop or bool(thread and (bound == thread if bound else
                row.get("origin_mode") == "scheduled" and row.get("notify_weixin") is True))
            if not allowed:
                return "NOT_FOUND", None
            point = _date(row.get("executed_at"))
            if point and point < now - timedelta(days=KEEP_DAYS):
                return "EXPIRED", None
            summary = safe_weixin_run_text(row.get("summary"), None)
            if point and point <= now + timedelta(minutes=1) and summary:
                return "FOUND", {"summary": summary, "archived_at": None, **_report_facts(row, summary)}
            break
    return "NOT_FOUND", None


def read_report(team_store, run_id, thread, *, now=None):
    if not thread:
        return None
    _, result = _lookup(team_store, run_id, thread=thread, now=now)
    return result["summary"] if result else None


def inspect_report(team_store, run_id, *, requested_account_id, now=None):
    if requested_account_id != team_store.account_id:
        return {"status": "ACCOUNT_MISMATCH"}
    status, report = _lookup(team_store, run_id, desktop=True, now=now)
    return {"status": status, "run_id": run_id if status != "INVALID_RUN_ID" else None,
            "account_id": team_store.account_id, "report": report, "execution_authority": False}
