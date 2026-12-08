"""Deterministic selection among sources admitted by a market-data owner."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from threading import RLock
from time import monotonic
from typing import Callable


_TRANSIENT = frozenset({
    "FREE_DATA_UPSTREAM_UNAVAILABLE", "FREE_DATA_INTRADAY_UNAVAILABLE",
    "FREE_DATA_OPERATION_TIMEOUT", "FREE_DATA_INTRADAY_TIMEOUT",
    "FREE_DATA_INTRADAY_WORKER_UNAVAILABLE", "FREE_DATA_INTRADAY_WORKER_FAILED",
    "FREE_DATA_CLIENT_MISSING", "FREE_DATA_CLIENT_IMPORT_FAILED",
    "FREE_DATA_RATE_LIMITED", "FREE_DATA_UPSTREAM_RATE_LIMITED", "FREE_DATA_EMPTY", "FREE_DATA_INTRADAY_EMPTY",
    "FREE_DATA_BSE_HISTORY_MISSING", "FREE_DATA_BSE_INTRADAY_MISSING",
    "MARKET_DATA_EMPTY", "MARKET_SOURCE_STALE", "MARKET_PROVIDER_CAPABILITY_UNAVAILABLE",
    "TUSHARE_RATE_LIMITED", "BACKTEST_HISTORY_PROVIDER_CLIENT_MISSING",
    "TimeoutError", "ConnectionError", "ConnectTimeout", "ReadTimeout",
})


def can_switch_source(code: str) -> bool:
    return code in _TRANSIENT


def source_selection(purpose, state, *, source=None, upstream=None, data_at=None,
                     reason=None, locked=None):
    return {
        "purpose": purpose, "state": state, "current_source": source,
        "upstream": upstream, "data_at": data_at, "reason_code": reason,
        "locked_source": locked,
    }


@dataclass(frozen=True)
class MarketSourceCandidate:
    source: str
    upstream: str
    read: Callable
    cost: int = 0


class MarketSourceUnavailable(RuntimeError):
    def __init__(self, code, selection):
        self.code = code
        self.selection = selection
        super().__init__(code)


@dataclass
class _Health:
    code: str
    retry_at: float
    passes: int = 0


@dataclass
class _Scope:
    active: str | None = None
    health: dict[str, _Health] = field(default_factory=dict)


class MarketSourceSelector:
    """Route reads only; owners pass candidates after applying their own gates."""

    def __init__(self, clock=monotonic):
        self._clock = clock
        self._lock = RLock()
        self._stripes = tuple(RLock() for _ in range(16))
        self._scopes = OrderedDict()
        self._rate_limited_until = {}

    def read(self, purpose, scope, candidates, *, errors, data_at):
        key = (purpose, scope)
        with self._stripes[hash(key) % len(self._stripes)]:
            with self._lock:
                state = self._scopes.setdefault(key, _Scope())
                self._scopes.move_to_end(key)
                if len(self._scopes) > 64:
                    self._scopes.popitem(last=False)
            return self._select(purpose, state, candidates, errors, data_at)

    def _select(self, purpose, state, candidates, errors, data_at):
        # Input order is the owner's priority for sources of the same cost.
        ordered = {}
        for candidate in sorted(candidates, key=lambda item: item.cost):
            ordered.setdefault(candidate.upstream, candidate)
        preferred = next(iter(ordered), None)
        active = state.active
        code = "MARKET_SOURCE_NOT_READY"
        now = self._clock()
        attempted = set()

        def attempt(candidate):
            nonlocal code
            upstream = candidate.upstream
            attempted.add(upstream)
            with self._lock:
                rate_limit = self._rate_limited_until.get(upstream, 0)
            if self._clock() < rate_limit:
                code = "FREE_DATA_RATE_LIMITED"
                state.health[upstream] = _Health(code, rate_limit)
                return None
            try:
                return candidate.read()
            except errors as exc:
                code = exc.code
                if not can_switch_source(code):
                    raise MarketSourceUnavailable(code, source_selection(
                        purpose, "UNAVAILABLE", reason=code,
                    )) from exc
                limited = "RATE_LIMIT" in code
                retry_at = self._clock() + (120 if limited else 30)
                if limited:
                    with self._lock:
                        self._rate_limited_until[upstream] = retry_at
                state.health[upstream] = _Health(code, retry_at)
                return None

        sequence = ([ordered[active]] if active in ordered else []) + [
            candidate for upstream, candidate in ordered.items() if upstream != active
        ]
        for candidate in sequence:
            health = state.health.get(candidate.upstream)
            if health is not None and now < health.retry_at:
                code = health.code
                continue
            result = attempt(candidate)
            if result is None:
                continue
            # No earlier candidate served this read, so a healthy result from
            # a cooled source can serve it immediately.
            state.health.pop(candidate.upstream, None)

            # A working fallback stays active. Probe only the preferred source
            # after cooling down, and require two separated successful reads.
            primary_health = state.health.get(preferred)
            if (candidate.upstream != preferred and primary_health is not None
                    and now >= primary_health.retry_at and preferred not in attempted):
                try:
                    probe = attempt(ordered[preferred])
                except MarketSourceUnavailable as exc:
                    state.health[preferred] = _Health(exc.code, self._clock() + 120)
                    probe = None
                if probe is not None:
                    primary_health.passes += 1
                    if primary_health.passes >= 2:
                        candidate, result = ordered[preferred], probe
                        del state.health[preferred]
                    else:
                        primary_health.retry_at = self._clock() + 5

            state.active = candidate.upstream
            if candidate.upstream != preferred:
                primary_health = state.health.get(preferred)
                reason = primary_health.code if primary_health else "MARKET_SOURCE_FALLBACK"
                disposition = "DEGRADED"
            else:
                reason = "MARKET_SOURCE_RECOVERED" if active is not None and active != preferred else None
                disposition = "READY"
            return result, source_selection(
                purpose, disposition, source=candidate.source, upstream=candidate.upstream,
                data_at=data_at(result), reason=reason,
            )

        # If the last active source failed, let a cooled source be considered
        # on a later request even when no fallback could serve this attempt.
        state.active = None
        raise MarketSourceUnavailable(code, source_selection(
            purpose, "UNAVAILABLE", reason=code,
        ))
