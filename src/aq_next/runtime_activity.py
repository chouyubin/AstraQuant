"""Nonblocking operational telemetry. Never an execution authority.

Uses wall/monotonic time for display only; financial decisions still require
the bounded trusted clock and the serialized application/ledger gates.
"""
from datetime import datetime, timezone
from threading import RLock
from time import monotonic


def _now():
    return datetime.now(timezone.utc).isoformat()


class RuntimeActivity:
    def __init__(self):
        self._lock = RLock()
        self._sequence = 0
        self._active = {}
        self._updated_at = _now()
        self._last_completed = None

    def begin(self, kind, task_key=None):
        with self._lock:
            self._sequence += 1
            token = self._sequence
            self._active[token] = dict(operation=kind, task_key=task_key,
                                       phase="QUEUED", started_at=_now(), _started=monotonic())
            self._updated_at = _now()
            return token

    def phase(self, token, phase, *, task_key=None):
        with self._lock:
            current = self._active.get(token)
            if current is not None:
                current["phase"] = phase
                if task_key is not None:
                    current["task_key"] = task_key
                self._updated_at = _now()

    def finish(self, token, outcome=None, *, error=None):
        with self._lock:
            current = self._active.pop(token, None)
            if current is None:
                return
            self._updated_at = _now()
            self._last_completed = dict(operation=current["operation"],
                                        status=outcome or ("FAILED" if error else "COMPLETED"),
                                        error=error, finished_at=self._updated_at)

    def snapshot(self, *, worker_enabled=False, worker_running=False, last_error=None, closed=False):
        with self._lock:
            entries = list(self._active.values())
            active = next((item for item in entries if item["phase"] == "RUNNING"), entries[0] if entries else None)
            current = None if active is None else {key: value for key, value in active.items() if not key.startswith("_")}
            if current is not None:
                current["elapsed_seconds"] = max(0, int(monotonic() - active["_started"]))
            return dict(schema="AQN-RUNTIME-ACTIVITY/1", observed_at=_now(), updated_at=self._updated_at,
                        worker_enabled=bool(worker_enabled), worker_running=bool(worker_running) and not closed,
                        closed=bool(closed), current=current, queued_count=sum(item["phase"] == "QUEUED" for item in entries),
                        last_completed=dict(self._last_completed) if self._last_completed else None,
                        last_error=last_error, execution_authority=False)
