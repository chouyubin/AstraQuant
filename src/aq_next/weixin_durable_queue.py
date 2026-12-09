"""Durable Weixin send claims and bounded delivery retries."""
import re

RETRY_SECONDS = (2, 5, 15)
CLAIM_SECONDS = 120
KEEP_SECONDS = 30 * 24 * 60 * 60
_TASK_EVENT = re.compile(r"TASKRUN-[A-F0-9]{16}\Z")


def requires_claim(delivery_id):
    return bool(_TASK_EVENT.fullmatch(delivery_id))


def can_send(row, now):
    return not row.get("send_claimed_at") and not row.get("delivery_state") and row.get("retry_at", 0) <= now


def expire_claims(state, now):
    changed = False
    for delivery_id, row in state["deliveries"].items():
        sent = row.get("send_claimed_at")
        if sent and sent + CLAIM_SECONDS <= now and not row.get("delivery_state"):
            row["delivery_state"] = "UNKNOWN"
            state["last_delivery"] = {"id": delivery_id, "ok": False, "at": int(now), "retry_at": None,
                                      "error": "WEIXIN_DELIVERY_UNKNOWN"}
            changed = True
    return changed


def fail_delivery(row, now, *, ambiguous):
    # A late failure or duplicate ACK must never change a terminal receipt
    # back into retryable state.
    if row.get("delivery_state") in {"UNKNOWN", "EXHAUSTED"}:
        return None, "WEIXIN_DELIVERY_" + row["delivery_state"]
    if ambiguous:
        row["delivery_state"] = "UNKNOWN"
        return None, "WEIXIN_DELIVERY_UNKNOWN"
    attempts = row.get("failed_attempts", 0)
    row["failed_attempts"] = attempts + 1
    row.pop("send_claimed_at", None)
    if attempts >= len(RETRY_SECONDS):
        row["delivery_state"] = "EXHAUSTED"
        return None, "WEIXIN_DELIVERY_EXHAUSTED"
    row["retry_at"] = now + RETRY_SECONDS[attempts]
    return row["retry_at"], "WEIXIN_DELIVERY_FAILED"


def prune_transport_state(state, now):
    """Keep in-flight ambiguity until it can no longer be a normal replay."""
    if now - state.get("last_transport_prune_at", 0) < 3600:
        return False
    for key in ("messages", "deliveries"):
        rows = state[key]
        for identifier, row in tuple(rows.items()):
            if not isinstance(row.get("at"), (int, float)):
                row["at"] = now
            elif now - row["at"] >= KEEP_SECONDS:
                del rows[identifier]
    state["last_transport_prune_at"] = now
    return True


def research_ack(run):
    suffix = "完成后推送微信。" if run["notify_weixin"] else f"可发送「详情 #{run['run_id']}」查询，不会推送。"
    return f"已受理只读研究 #{run['run_id']}，{suffix}"


def enqueue_research(team, *, thread, request_id, goal, kind, now, existing_only=False, notify_weixin=True):
    """Commit the work + stable ACK identity together in the existing scheduler store."""
    from aq_next.sandbox_scheduled_tasks import _run_record, _save, retain_task_runs
    from aq_next.home_conversation import contains_sensitive_home_text

    if not thread or not re.fullmatch(r"WX-[a-f0-9]{64}", request_id) or contains_sensitive_home_text(goal):
        return "此请求不能进入微信后台队列。"
    with team._lock:
        state = team._load_unlocked()
        runs = state["scheduled_task_runs"]
        prior = next((row for row in reversed(runs) if row.get("weixin_request_id") == request_id
                      and row.get("weixin_delivery_thread") == thread), None)
        if prior is not None:
            return research_ack(prior)
        if existing_only:
            return None
        if sum(bool(row.get("weixin_delivery_thread")) and row["status"] in {"QUEUED", "RUNNING"} for row in runs) >= 10:
            return "微信后台已有 10 项待处理，请稍后重新发送。"
        task = {"task_id": "WEIXIN-ONCE-" + request_id[3:19].upper(), "name": "微信只读研究",
                "notify_weixin": notify_weixin, "notify_desktop": False}
        run = _run_record(task, now, now, "QUEUED", origin_channel="weixin", origin_mode="ad_hoc")
        run.update(weixin_request_id=request_id, weixin_delivery_thread=thread, ad_hoc_goal=goal, ad_hoc_kind=kind,
                   tier_outcome={"tier": "research_only", "read_only": True})
        state["scheduled_task_runs"] = retain_task_runs(runs + [run])
        _save(team, state)
        return research_ack(run)
