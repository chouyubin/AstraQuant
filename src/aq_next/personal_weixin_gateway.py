"""Own the private OpenClaw gateway used by the active desktop profile."""
from __future__ import annotations

from http.client import HTTPConnection, HTTPException
import json
import threading
import time

from aq_next.personal_weixin_login import _launch, _stop


GATEWAY_STARTUP_TIMEOUT = 90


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
    def __init__(self, *, prepare, startup_timeout=GATEWAY_STARTUP_TIMEOUT):
        self._prepare = prepare
        self._startup_timeout = startup_timeout
        self._condition = threading.Condition()
        self._closed = threading.Event()
        self._worker = None
        self._process = None
        self._state = "IDLE"
        self._error = None

    def ensure_running(self):
        with self._condition:
            if self._closed.is_set() or (self._worker is not None and self._worker.is_alive()):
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

    def wait_ready(self, timeout):
        with self._condition:
            self._condition.wait_for(lambda: self._state != "STARTING", timeout)
            return self._state == "READY"

    def close(self, timeout=5) -> bool:
        with self._condition:
            self._closed.set()
            self._set("CLOSED")
            self._stop_process()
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

    def _stop_process(self):
        if self._process is not None:
            _stop(*self._process)
            self._process = None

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
            with self._condition:
                self._process = (process, job)
                if self._closed.is_set():
                    self._stop_process()
                    return
            error = self._monitor(process, int(port))
        except (OSError, RuntimeError, ValueError):
            pass
        finally:
            with self._condition:
                self._stop_process()
            if process is not None:
                process.wait()
            with self._condition:
                if not self._closed.is_set():
                    self._set("FAILED", error)

    def _monitor(self, process, port):
        deadline = time.monotonic() + self._startup_timeout
        was_ready = False
        while not self._closed.is_set() and process.poll() is None:
            ready = _is_ready(port) and process.poll() is None
            with self._condition:
                if self._closed.is_set():
                    break
                if ready:
                    was_ready = True
                    self._set("READY")
                elif was_ready:
                    self._set("FAILED", "NOT_READY")
                elif time.monotonic() >= deadline:
                    return "NOT_READY"
            self._closed.wait(1 if was_ready else 0.2)
        return "EXITED"
