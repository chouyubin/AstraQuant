"""Account-owned mobile report retention outside the operational run cache."""
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
import re

from aq_next.weixin_delivery import safe_weixin_run_text

KEEP_DAYS = 30
MAX_REPORTS = 150
_RUN = re.compile(r"[A-F0-9]{16}\Z")


def _date(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.tzinfo else None
    except (TypeError, ValueError):
        return None


def _recent(rows, now):
    if not isinstance(rows, list):
        return []
    since = now - timedelta(days=KEEP_DAYS)
    return [row for row in rows if isinstance(row, dict)
            and (stamp := _date(row.get("archived_at"))) is not None and since <= stamp <= now + timedelta(minutes=1)]


def retain_read_only_report(state, run, *, research_only, now):
    """Called in the same commit that publishes a successful, already-authorized report."""
    run_id = run.get("run_id")
    if not (research_only and run.get("status") == "COMPLETED" and isinstance(run_id, str)
            and _RUN.fullmatch(run_id) and
            (run.get("weixin_delivery_thread") or run.get("origin_mode") == "scheduled" and run.get("notify_weixin"))):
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
    })
    state["weixin_report_archive"] = prior[-MAX_REPORTS:]


def read_report(team_store, run_id, thread, *, now=None):
    if not isinstance(run_id, str) or not _RUN.fullmatch(run_id) or not thread:
        return None
    now = now or datetime.now(timezone.utc)
    with team_store._lock:
        state = team_store._load_unlocked()
        archives = _recent(state.get("weixin_report_archive"), now)
        for row in reversed(archives):
            if row.get("run_id") != run_id:
                continue
            bound = row.get("weixin_delivery_thread")
            allowed = bound == thread if bound else row.get("scheduled") is True
            return safe_weixin_run_text(row.get("summary"), None) if allowed else None
        # Upgrade compatibility: old cache rows without a durable archive.
        for row in reversed(state["scheduled_task_runs"]):
            if row.get("run_id") != run_id or row.get("status") != "COMPLETED":
                continue
            timestamp = _date(row.get("executed_at"))
            tier = row.get("tier_outcome")
            if not isinstance(tier, Mapping) or tier.get("tier") != "research_only" or timestamp is None:
                return None
            if not now - timedelta(days=KEEP_DAYS) <= timestamp <= now + timedelta(minutes=1):
                return None
            bound = row.get("weixin_delivery_thread")
            allowed = bound == thread if bound else (
                row.get("origin_mode") == "scheduled" and row.get("notify_weixin") is True
            )
            if allowed:
                return safe_weixin_run_text(row.get("summary"), None)
            return None
    return None
