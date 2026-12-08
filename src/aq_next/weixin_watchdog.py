"""Describe bridge heartbeat without guessing the external login state."""
HEARTBEAT_WRITE_SECONDS = 60
HEARTBEAT_STALE_SECONDS = 120


def record_bridge_poll(state, now):
    last = state.get("last_bridge_poll_at", 0)
    if now - last >= HEARTBEAT_WRITE_SECONDS or now < last:
        state["last_bridge_poll_at"] = int(now)
        return True
    return False


def bridge_heartbeat(state, now):
    if not state.get("enabled") or not state.get("notifications_enabled"):
        return "DISABLED"
    last = state.get("last_bridge_poll_at")
    if last is None:
        return "UNOBSERVED"
    return "RECENT" if 0 <= now - last <= HEARTBEAT_STALE_SECONDS else "STALE"
