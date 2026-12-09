"""Describe bridge heartbeat without guessing the external login state."""
HEARTBEAT_WRITE_SECONDS = 60
HEARTBEAT_STALE_SECONDS = 120


def record_bridge_poll(state, now):
    last = state.get("last_bridge_poll_at")
    if last is None or now - last >= HEARTBEAT_WRITE_SECONDS or now < last:
        state["last_bridge_poll_at"] = int(now)
        return True
    return False


def bridge_heartbeat(state, now):
    """Only a local poll receipt. It proves neither login nor terminal/send health."""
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


def probe_model_directories(team, settings):
    """Check granted cloud routes with directory GETs only. Never infer chat health."""
    from dataclasses import replace
    from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
    from aq_next.providers.openai_compatible import ConnectionStatus, OpenAICompatibleProvider
    from aq_next.sandbox_multi_agent import _resolve_model_route

    unverified = {"primary": "NOT_AUTHORIZED", "backup": "NOT_AUTHORIZED"}
    primary = team.bind_cloud_context(settings, {"channel": "weixin"}, weixin=True)
    if not callable(primary.get("_cloud_grant_check")):
        return unverified

    def resolve(grant):
        config, key, option = _resolve_model_route(
            settings, requested_service=grant["service_id"], requested_model=grant["model"],
        )
        if (not option.get("remote") or option.get("connection_id") != grant["connection_id"]):
            raise ValueError("route changed")
        validate_user_endpoint(config)
        return config, key

    def probe(grant, config, key):
        grant["_cloud_grant_check"](config, key)
        provider = OpenAICompatibleProvider(replace(config, timeout=min(config.timeout, 4), max_retries=0), key)
        status = provider.test_connection(model=grant["model"]).status
        grant["_cloud_grant_check"](config, key)
        return {
            ConnectionStatus.CONNECTED: "MODEL_LISTED",
            ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY: "DIRECTORY_UNAVAILABLE",
        }.get(status, status.value)

    errors = (ConfiguredModelError, ValueError, OSError)
    result = dict(unverified)
    try:
        config, key = resolve(primary)
        result["primary"] = probe(primary, config, key)
    except errors:
        return {**result, "primary": "UNVERIFIED"}
    for entry in reversed(team.sandbox_cloud_permissions(settings, {})["grants"]):
        if entry.get("weixin") is not True or entry["service_id"] == primary["service_id"]:
            continue
        selector = {name: entry[name] for name in ("service_id", "model", "connection_id")}
        backup = team.bind_cloud_context(settings, selector, weixin=True)
        if not callable(backup.get("_cloud_grant_check")):
            continue
        try:
            alt_config, alt_key = resolve(backup)
            if alt_config.protocol != config.protocol:
                continue
            result["backup"] = probe(backup, alt_config, alt_key)
        except errors:
            result["backup"] = "UNVERIFIED"
        break
    return result


_PREOPEN_WINDOW = "08:45–09:00 Asia/Shanghai (weekdays)"
_PREOPEN_RECENT_SECONDS = 15 * 60


def receipt_health(observed_at, now, *, live_probe=False, fresh_seconds=_PREOPEN_RECENT_SECONDS):
    """An ACK, login binding or cached observation can't prove a live delivery."""
    from math import isfinite

    if (type(observed_at) not in (int, float) or not isfinite(observed_at)
            or not 0 < observed_at <= now):
        return "not_observed"
    if now - observed_at > fresh_seconds:
        return "historical"
    return "live_ok" if live_probe else "recent"


class PreopenCanary:
    """In-memory, read-only pre-open check; no replay of a missed host window."""

    def __init__(self):
        from threading import Lock

        self._lock = Lock()
        self._last_day = None
        self._last = None

    def tick(self, now, sample):
        from zoneinfo import ZoneInfo

        local = now.astimezone(ZoneInfo("Asia/Shanghai"))
        minute = local.hour * 60 + local.minute
        if local.weekday() >= 5 or not 525 <= minute < 540:
            return False
        with self._lock:
            if self._last_day is not None and local.date() <= self._last_day:
                return False
            self._last_day = local.date()
        try:
            checks = sample(now)
        except Exception:
            checks = {"error_code": "PREOPEN_LOCAL_EVIDENCE_UNAVAILABLE"}
        with self._lock:
            self._last = {"observed_at": now.timestamp(), **checks}
        return True

    def status(self, now):
        with self._lock:
            last = self._last
        return {"window": _PREOPEN_WINDOW, "missed_window": "skip",
                "state": receipt_health(last["observed_at"] if last else None, now.timestamp()),
                "last": last}


def storage_totals(state, bridge, *, workspace_bytes=0, backup_bytes=None):
    """Logical UTF-8 hot/archive bytes; filesystem bytes for the backup tree."""
    import json

    def size(items):
        return sum(len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
                   for value in items)

    return {
        "hot_conversation_bytes": (workspace_bytes + size(bridge.get("messages", {}).values())
                                   if workspace_bytes is not None else None),
        "archive_bytes": size(state.get("weixin_report_archive", ())),
        "backup_bytes": backup_bytes,
    }


def backup_tree_bytes(root):
    """Count regular backup files; never traverse symlinks or reparse points."""
    import os
    import stat

    if root is None:
        return None

    def count(path):
        info = os.stat(path, follow_symlinks=False)
        if (stat.S_ISLNK(info.st_mode)
                or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
            return 0
        if stat.S_ISREG(info.st_mode):
            return info.st_size
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(path) as entries:
                return sum(count(entry.path) for entry in entries)
        return 0

    try:
        return count(root)
    except FileNotFoundError:
        return 0 if not root.exists() else None
    except OSError:
        return None
