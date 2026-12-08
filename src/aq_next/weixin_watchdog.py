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


class SourceCircuit:
    """Local rolling breaker; isolated by profile, account and source name."""
    def __init__(self, clock=None):
        from collections import OrderedDict
        from threading import Lock
        from time import monotonic

        self._clock = clock or monotonic
        self._lock = Lock()
        self._state = OrderedDict()

    def open(self, key):
        with self._lock:
            row = self._state.get(key)
            return bool(row and row[1] > self._clock())

    def record(self, key, ok):
        with self._lock:
            if ok:
                self._state.pop(key, None)
                return
            now = self._clock()
            failures, until = self._state.pop(key, ((), 0))
            failures = [stamp for stamp in failures if now - stamp <= 120] + [now]
            self._state[key] = (([] if len(failures) >= 3 else failures),
                                max(until, now + 300) if len(failures) >= 3 else until)
            if len(self._state) > 256:
                self._state.popitem(last=False)


SOURCE_CIRCUIT = SourceCircuit()


class SourceTemporarilyOpen(RuntimeError):
    code = "SOURCE_CIRCUIT_OPEN"


def watch_source(key, runner):
    if SOURCE_CIRCUIT.open(key):
        raise SourceTemporarilyOpen()
    try:
        result = runner()
    except Exception as exc:
        # Business errors, policy refusals and cancellations aren't upstream health.
        code = getattr(exc, "code", "")
        if isinstance(exc, (TimeoutError, ConnectionError)) or code in {
            "TIMEOUT", "TOOL_TIMEOUT", "UPSTREAM_5XX", "NETWORK_ERROR",
        }:
            SOURCE_CIRCUIT.record(key, False)
        raise
    SOURCE_CIRCUIT.record(key, True)
    return result


def backup_receipt_freshness(read_status, now):
    """Project age of the owning host's last scheduled backup receipt, not restore health."""
    from datetime import datetime, timedelta

    if not callable(read_status):
        return "UNVERIFIED"
    try:
        status = read_status()
        if (not isinstance(status, dict) or status.get("schema") != "AQN-PROFILE-BACKUP-SCHEDULE/1"
                or status.get("error_code") == "PROFILE_BACKUP_SCHEDULE_STATE_INVALID"):
            return "UNVERIFIED"
        reported = status.get("last_success_at")
        if reported is None:
            return "NO_SUCCESS_RECEIPT"
        captured = datetime.fromisoformat(reported)
        age = now - captured
    except (OSError, ValueError, TypeError, RuntimeError, OverflowError):
        return "UNVERIFIED"
    if age < timedelta():
        return "UNVERIFIED"
    return "FRESH" if age <= timedelta(hours=36) else "STALE"


def due_daily_canary(state, now):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    local = datetime.fromtimestamp(now, ZoneInfo("Asia/Shanghai"))
    day = local.date().isoformat()
    if local.hour >= 9 and (state.get("last_daily_canary") or {}).get("day") != day:
        return day
    return None
