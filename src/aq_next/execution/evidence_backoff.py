"""Operational polling limits. These records have no settlement authority.

Legacy orders past their window start with a five-minute delay on every new
process. Restarting cannot turn an exhausted historical query into a per-second
poll. The order and all resource reservations remain in the ledger unchanged.
"""
from dataclasses import dataclass
from functools import wraps
from threading import RLock
from time import monotonic


_DELAYS = (5, 15, 30, 60, 120, 300)
_LEGACY_DELAY = 300
_MAX_ATTEMPTS = 8


def _synchronized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return call


@dataclass
class _Entry:
    next_at: float
    legacy_overdue: bool
    attempts: int = 0
    reason: str = "EVIDENCE_NOT_YET_OBSERVED"
    blocked: bool = False


class EvidenceBackoff:
    """Owned by the application's serialized fill worker; no wall-clock trust."""

    def __init__(self, *, timer=monotonic):
        self._timer = timer
        self._lock = RLock()
        self._entries: dict[str, _Entry] = {}

    @_synchronized
    def observe(self, order_id: str, *, legacy_overdue: bool = False) -> None:
        """Expose a pending order without counting a network attempt."""
        if order_id not in self._entries:
            now = self._timer()
            self._entries[order_id] = _Entry(
                now + (_LEGACY_DELAY if legacy_overdue else 0), legacy_overdue,
            )

    @_synchronized
    def claim(self, order_id: str, *, legacy_overdue: bool = False) -> bool:
        now = self._timer()
        entry = self._entries.get(order_id)
        if entry is None:
            entry = _Entry(now + (_LEGACY_DELAY if legacy_overdue else 0), legacy_overdue)
            self._entries[order_id] = entry
        if legacy_overdue and not entry.legacy_overdue:
            entry.legacy_overdue = True
            # Closing the market window begins a separate, finite historical
            # evidence budget. Earlier live-window attempts cannot exhaust it.
            entry.attempts = 0
            entry.next_at = max(entry.next_at, now + _LEGACY_DELAY)
        if entry.blocked or now < entry.next_at:
            return False
        # Charge an attempt before doing any I/O, including a request whose
        # caller raises or whose response never produces qualified evidence.
        entry.attempts += 1
        entry.next_at = now + (_LEGACY_DELAY if entry.legacy_overdue
                               else _DELAYS[min(entry.attempts - 1, len(_DELAYS) - 1)])
        # While an order still has a live reference window, keep trying at the
        # capped rate. Permanently stopping after a few early empty responses
        # would prevent a later valid reference from ever being considered.
        if entry.legacy_overdue and entry.attempts >= _MAX_ATTEMPTS:
            entry.blocked = True
        return True

    @_synchronized
    def note(self, order_id: str, *, reason: str = "EVIDENCE_NOT_YET_OBSERVED") -> None:
        entry = self._entries.get(order_id)
        if entry is not None:
            # Never serialize upstream error text, URLs, or credentials.
            entry.reason = reason if reason in {
                "EVIDENCE_NOT_YET_OBSERVED", "SOURCE_UNAVAILABLE", "CONFIRMATION_PENDING",
                "WAITING_FOR_KNOWLEDGE_TIME",
            } else "SOURCE_UNAVAILABLE"

    @_synchronized
    def discard_terminal(self, pending_order_ids) -> None:
        pending = set(pending_order_ids)
        self._entries = {key: value for key, value in self._entries.items() if key in pending}

    @_synchronized
    def snapshot(self) -> tuple[dict, ...]:
        now = self._timer()
        return tuple({
            "order_id": key,
            "status": ("LEGACY_EVIDENCE_BLOCKED" if entry.legacy_overdue else "EVIDENCE_BLOCKED")
                      if entry.blocked else "WAITING_FOR_EVIDENCE",
            "attempt_count": entry.attempts,
            "reason": entry.reason,
            "next_retry_seconds": None if entry.blocked else max(0, int(entry.next_at - now + 0.999)),
            "legacy_window_closed": entry.legacy_overdue,
            "execution_authority": False,
        } for key, entry in sorted(self._entries.items()))
