"""Own the private OpenClaw gateway used by the active desktop profile."""
from __future__ import annotations

from http.client import HTTPConnection, HTTPException
import json
import threading
import time

from aq_next.personal_weixin_login import _launch, _stop


GATEWAY_STARTUP_TIMEOUT = 90
GATEWAY_RECONNECT_TIMEOUT = 12
GATEWAY_RESTART_COOLDOWN = 20


def _is_ready(port):
    connection = HTTPConnection("127.0.0.1", port, timeout=1)
    try:
        connection.request("GET", "/readyz")
        response = connection.getresponse()
        if response.status != 200:
            return False
        result = json.loads(response.read(8192))
        return isinstance(result, dict) and result.get("ready") is True
    except (OSError, HTTPException, ValueError):
        return False
    finally:
        connection.close()


class WeixinGateway:
    def __init__(self, *, prepare, startup_timeout=GATEWAY_STARTUP_TIMEOUT,
                 reconnect_timeout=GATEWAY_RECONNECT_TIMEOUT, restart_cooldown=GATEWAY_RESTART_COOLDOWN):
        self._prepare = prepare
        self._startup_timeout = startup_timeout
        self._reconnect_timeout = reconnect_timeout
        self._restart_cooldown = restart_cooldown
        self._restart_after = 0.0
        self._condition = threading.Condition()
        self._closed = threading.Event()
        self._worker = None
        self._last_ready_at = None
        self._state = "IDLE"
        self._error = None

    def ensure_running(self):
        with self._condition:
            if (self._closed.is_set() or (self._worker is not None and self._worker.is_alive())
                    or time.monotonic() < self._restart_after):
                return
            self._set("STARTING")
            self._worker = threading.Thread(target=self._run, daemon=True)
            self._worker.start()

    def status(self):
        with self._condition:
            result = {"state": self._state}
            if self._error:
                result["error"] = "PERSONAL_WEIXIN_GATEWAY_" + self._error
            return result

    def observed_hosting(self, now):
        """Use the existing loopback probe; never restart or contact Weixin."""
        from aq_next.weixin_watchdog import receipt_health

        with self._condition:
            return receipt_health(self._last_ready_at, now, live_probe=self._state == "READY",
                                  fresh_seconds=3)

    def wait_ready(self, timeout):
        with self._condition:
            self._condition.wait_for(lambda: self._state not in {"STARTING", "RECONNECTING"}, timeout)
            return self._state == "READY"

    def close(self, timeout=5) -> bool:
        with self._condition:
            self._closed.set()
            self._set("CLOSED")
            worker = self._worker
        if worker is None:
            return True
        if worker is threading.current_thread():
            return False
        worker.join(timeout=max(timeout, 0))
        return not worker.is_alive()

    def _set(self, state, error=None):
        self._state, self._error = state, error
        self._condition.notify_all()

    def _run(self):
        process = None
        error = "START_FAILED"
        try:
            prefix, env = self._prepare(self._closed)
            port = env.get("OPENCLAW_GATEWAY_PORT", "")
            if not port.isascii() or not port.isdigit() or len(port) > 5 or not 1 <= int(port) <= 65535:
                error = "CONFIG_INVALID"
                return
            with self._condition:
                if self._closed.is_set():
                    return
            process, job = _launch([*prefix, "gateway", "run", "--bind", "loopback"], env, capture=False)
            error = self._monitor(process, int(port))
        except (OSError, RuntimeError, ValueError):
            pass
        finally:
            # A retiring child is reaped by the sole worker, without holding
            # the status lock or blocking the desktop caller of close().
            if process is not None:
                try:
                    _stop(process, job)
                finally:
                    process.wait()
            with self._condition:
                if not self._closed.is_set():
                    self._restart_after = time.monotonic() + self._restart_cooldown
                    self._set("FAILED", error)

    def _monitor(self, process, port):
        startup_deadline = time.monotonic() + self._startup_timeout
        reconnect_deadline = None
        was_ready = False
        while not self._closed.is_set() and process.poll() is None:
            ready = _is_ready(port) and process.poll() is None
            now = time.monotonic()
            with self._condition:
                if self._closed.is_set():
                    break
                if ready:
                    was_ready = True
                    reconnect_deadline = None
                    self._last_ready_at = time.time()
                    self._set("READY")
                elif was_ready:
                    if reconnect_deadline is None:
                        reconnect_deadline = now + self._reconnect_timeout
                        self._set("RECONNECTING")
                    if now >= reconnect_deadline:
                        return "RECONNECT_TIMEOUT"
                elif now >= startup_deadline:
                    return "NOT_READY"
            self._closed.wait(1 if ready else 0.1)
        return "EXITED"
