"""In-memory, single-owner close progress for assembled Paper resources.

This module deliberately contains no profile, ledger, or persistence access.
Its capabilities are process-local and are issued by the exact Bootstrap
admission object which owns a close attempt.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import math
import threading
import time
from types import MappingProxyType
from typing import Callable, Iterator
from uuid import uuid4


_ISSUER = object()
_RESOURCE_CLOSE_TIMEOUT_INVALID = "PAPER_RESOURCE_CLOSE_TIMEOUT_INVALID"


class PaperCloseError(RuntimeError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class CloseCapabilityError(PaperCloseError):
    pass


class BootstrapCloseGeneration:
    """Opaque exact-instance capability for one Bootstrap close generation."""

    __slots__ = ("_issuer", "_gate", "_close_id", "_generation")

    def __init__(self, *, _issuer: object, gate: "PaperCloseAdmission", close_id: str, generation: int):
        if _issuer is not _ISSUER:
            raise CloseCapabilityError("PAPER_CLOSE_CAPABILITY_INVALID")
        self._issuer = _issuer
        self._gate = gate
        self._close_id = close_id
        self._generation = generation

    @property
    def close_id(self) -> str:
        return self._close_id

    @property
    def generation(self) -> int:
        return self._generation

    def __copy__(self):
        raise TypeError("close capabilities cannot be copied")

    def __deepcopy__(self, memo):
        del memo
        raise TypeError("close capabilities cannot be copied")

    def __reduce__(self):
        raise TypeError("close capabilities cannot be serialized")


class CloseDeadline:
    """One invocation's immutable monotonic deadline."""

    __slots__ = ("_issuer", "_gate", "_generation", "_deadline_ns")

    def __init__(self, *, _issuer: object, gate: "PaperCloseAdmission", generation: BootstrapCloseGeneration, deadline_ns: int):
        if _issuer is not _ISSUER:
            raise CloseCapabilityError("PAPER_CLOSE_CAPABILITY_INVALID")
        self._issuer = _issuer
        self._gate = gate
        self._generation = generation
        self._deadline_ns = deadline_ns

    def remaining_seconds(self) -> float:
        return max(0.0, (self._deadline_ns - time.monotonic_ns()) / 1_000_000_000)

    def __copy__(self):
        raise TypeError("close capabilities cannot be copied")

    def __deepcopy__(self, memo):
        del memo
        raise TypeError("close capabilities cannot be copied")

    def __reduce__(self):
        raise TypeError("close capabilities cannot be serialized")


@dataclass(frozen=True)
class ResourceCloseStatus:
    schema: str
    cursor_id: str
    state: str
    next_action_index: int
    action_count: int
    active_action_id: str | None
    reason_code: str | None

    def as_dict(self) -> dict[str, object]:
        return {
            "schema": self.schema,
            "cursor_id": self.cursor_id,
            "state": self.state,
            "next_action_index": self.next_action_index,
            "action_count": self.action_count,
            "active_action_id": self.active_action_id,
            "reason_code": self.reason_code,
        }


@dataclass(frozen=True)
class PaperApplicationCloseProgress:
    schema: str
    close_id: str
    generation: int
    state: str
    phase: str
    active_research_dispatches: int
    active_application_write_scopes: int
    pending_paper_orders: int | None
    scheduler_pump_alive: bool | None
    research_worker_alive: bool | None
    resource_cursor_state: str
    resource_action_index: int | None
    resource_action_count: int | None
    remaining_seconds: float
    reason_code: str | None

    def as_dict(self) -> dict[str, object]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class BootstrapCloseAttempt:
    schema: str
    close_id: str
    generation: int | None
    state: str
    phase: str
    application_state: str
    resources_state: str
    active_bootstrap_calls: int
    active_application_write_scopes: int
    pending_paper_orders: int | None
    close_worker_alive: bool
    resource_action_index: int | None
    resource_action_count: int | None
    remaining_seconds: float
    reason_code: str | None

    def as_dict(self) -> dict[str, object]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class WorkbenchDrainStatus:
    schema: str
    state: str
    worker_count: int
    running_threads: int
    nonterminal_runs: int
    unknown_submissions: int
    unverified_scopes: int
    reason_code: str | None

    def as_dict(self) -> dict[str, object]:
        return dict(self.__dict__)


class PaperCloseScope:
    __slots__ = ("_gate", "_owner", "_operation", "_generation", "_entry_generation", "_active", "_thread", "_admitted")

    def __init__(self, gate, owner, operation, generation, entry_generation, *, _issuer):
        if _issuer is not _ISSUER:
            raise CloseCapabilityError("PAPER_CLOSE_CAPABILITY_INVALID")
        self._gate = gate
        self._owner = owner
        self._operation = operation
        self._generation = generation
        self._entry_generation = entry_generation
        self._active = True
        self._thread = threading.get_ident()
        self._admitted = False

    def recheck(self) -> None:
        self._gate._recheck_scope(self)

    def validate_entry(self) -> None:
        """Check the latch without marking the caller past its old-lock gate."""
        self._gate._validate_scope_entry(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        del exc_type, exc, tb
        self._gate._leave(self)
        return False

    def __copy__(self):
        raise TypeError("close scopes cannot be copied")

    def __deepcopy__(self, memo):
        del memo
        raise TypeError("close scopes cannot be copied")


class PaperCloseAdmission:
    """Shared short-lock admission/latch for one Bootstrap, App and Workbench."""

    _CLOSE_OPERATIONS = frozenset({
        "CLOSE_DRIVER", "PUMP_DRAIN", "RESOURCE_CLOSE", "WORKBENCH_DRAIN",
        "PAUSE_REMEDIATION", "STOP_REMEDIATION", "APP_LEGACY_CLOSE",
        "RESOURCE_CLOSE_COMPAT",
    })

    def __init__(self) -> None:
        self._condition = threading.Condition(threading.Lock())
        self._generation: BootstrapCloseGeneration | None = None
        self._deadline: CloseDeadline | None = None
        self._sequence = 0
        self._closed = False
        self._legacy_busy = False
        self._counts = {"BOOTSTRAP": 0, "APPLICATION": 0, "WORKBENCH": 0}
        self._operations: dict[tuple[str, str], int] = {}
        self._local = threading.local()

    @staticmethod
    def _validate_timeout(timeout_seconds: object) -> float:
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
            raise PaperCloseError(_RESOURCE_CLOSE_TIMEOUT_INVALID)
        value = float(timeout_seconds)
        if not math.isfinite(value) or not 0 < value <= 60:
            raise PaperCloseError(_RESOURCE_CLOSE_TIMEOUT_INVALID)
        return value

    def begin_generation(self, close_id: str, timeout_seconds: object) -> tuple[BootstrapCloseGeneration, CloseDeadline]:
        timeout = self._validate_timeout(timeout_seconds)
        with self._condition:
            if self._closed:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_IN_PROGRESS")
            if self._legacy_busy:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_BUSY")
            if (self._operations.get(("APPLICATION", "APP_LEGACY_CLOSE"), 0)
                    or self._operations.get(("BOOTSTRAP", "RESOURCE_CLOSE_COMPAT"), 0)):
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_BUSY")
            if self._generation is None:
                self._sequence += 1
                generation = BootstrapCloseGeneration(
                    _issuer=_ISSUER, gate=self, close_id=close_id, generation=self._sequence
                )
                self._generation = generation
            elif self._generation.close_id != close_id:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_IN_PROGRESS")
            generation = self._generation
            if self._deadline is not None and self._deadline._generation is generation:
                # The active driver owns this exact invocation deadline. A
                # retry deadline is issued only after that driver exits.
                return generation, self._deadline
            deadline = CloseDeadline(
                _issuer=_ISSUER,
                gate=self,
                generation=generation,
                deadline_ns=time.monotonic_ns() + int(timeout * 1_000_000_000),
            )
            self._deadline = deadline
            self._condition.notify_all()
            return generation, deadline

    def current_capabilities(self) -> tuple[BootstrapCloseGeneration | None, CloseDeadline | None]:
        with self._condition:
            return self._generation, self._deadline

    @contextmanager
    def legacy_close(self):
        with self._condition:
            if self._generation is not None:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_IN_PROGRESS")
            if self._legacy_busy:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_BUSY")
            self._legacy_busy = True
        try:
            yield
        finally:
            with self._condition:
                self._legacy_busy = False
                self._condition.notify_all()

    def issue_retry_deadline(self, generation: BootstrapCloseGeneration, timeout_seconds: object) -> CloseDeadline:
        timeout = self._validate_timeout(timeout_seconds)
        with self._condition:
            self._validate_locked(generation, None)
            deadline = CloseDeadline(
                _issuer=_ISSUER,
                gate=self,
                generation=generation,
                deadline_ns=time.monotonic_ns() + int(timeout * 1_000_000_000),
            )
            self._deadline = deadline
            return deadline

    def validate_capabilities(self, generation: object, deadline: object | None = None) -> None:
        """Validate a generation and, when supplied, its exact current deadline.

        A missing deadline is retained for status-only checks. Bounded work
        must use ``validate_bounded_capabilities`` so that ``None`` cannot be
        mistaken for a complete operation capability.
        """
        with self._condition:
            self._validate_locked(generation, deadline)

    def validate_bounded_capabilities(self, generation: object, deadline: object) -> None:
        """Require the exact issued generation/deadline pair for one bounded call."""
        if deadline is None:
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
        with self._condition:
            self._validate_locked(generation, deadline)

    def _validate_locked(self, generation: object, deadline: object | None) -> None:
        if (
            type(generation) is not BootstrapCloseGeneration
            or generation is not self._generation
            or generation._issuer is not _ISSUER
            or generation._gate is not self
            or (deadline is not None and (
                type(deadline) is not CloseDeadline
                or deadline is not self._deadline
                or deadline._issuer is not _ISSUER
                or deadline._gate is not self
                or deadline._generation is not generation
            ))
        ):
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")

    @contextmanager
    def enter(
        self,
        owner: str,
        operation: str,
        *,
        close_generation: BootstrapCloseGeneration | None = None,
    ) -> Iterator[PaperCloseScope]:
        if owner not in self._counts or not isinstance(operation, str) or not operation:
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_INVALID")
        parent = getattr(self._local, "scope", None)
        if parent is not None and parent._active and parent._thread == threading.get_ident():
            # A synchronous nested call is covered by its caller's scope.
            parent.recheck()
            yield parent
            return
        with self._condition:
            active = self._generation
            if self._legacy_busy and active is None and operation not in self._CLOSE_OPERATIONS:
                raise PaperCloseError("PAPER_BOOTSTRAP_CLOSE_BUSY")
            is_close = operation in self._CLOSE_OPERATIONS
            if active is not None:
                if close_generation is not active or not is_close:
                    raise PaperCloseError("PAPER_CLOSE_ADMISSION_LATCHED")
            elif close_generation is not None:
                raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
            self._counts[owner] += 1
            key = (owner, operation)
            self._operations[key] = self._operations.get(key, 0) + 1
            entry_generation = active
            scope = PaperCloseScope(
                self, owner, operation, close_generation, entry_generation, _issuer=_ISSUER
            )
        previous = getattr(self._local, "scope", None)
        self._local.scope = scope
        try:
            yield scope
        finally:
            self._local.scope = previous
            self._leave(scope)

    def _recheck_scope(self, scope: PaperCloseScope) -> None:
        if type(scope) is not PaperCloseScope or scope._gate is not self or not scope._active:
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_INVALID")
        if scope._thread != threading.get_ident():
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_INVALID")
        with self._condition:
            active = self._generation
            if scope._admitted:
                if scope._generation is not None and scope._generation is not active:
                    raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
                return
            self._validate_scope_entry_locked(scope, active)
            scope._admitted = True

    def _validate_scope_entry(self, scope: PaperCloseScope) -> None:
        if type(scope) is not PaperCloseScope or scope._gate is not self or not scope._active:
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_INVALID")
        if scope._thread != threading.get_ident():
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_INVALID")
        with self._condition:
            self._validate_scope_entry_locked(scope, self._generation)

    @staticmethod
    def _validate_scope_entry_locked(scope: PaperCloseScope, active) -> None:
        if active is not None and scope._generation is not active:
            raise PaperCloseError("PAPER_CLOSE_ADMISSION_LATCHED")
        if scope._generation is not None and scope._generation is not active:
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")

    def _leave(self, scope: PaperCloseScope) -> None:
        if type(scope) is not PaperCloseScope or scope._gate is not self or not scope._active:
            return
        with self._condition:
            scope._active = False
            self._counts[scope._owner] = max(0, self._counts[scope._owner] - 1)
            key = (scope._owner, scope._operation)
            count = self._operations.get(key, 0) - 1
            if count <= 0:
                self._operations.pop(key, None)
            else:
                self._operations[key] = count
            self._condition.notify_all()

    def recheck_current_scope(self) -> None:
        scope = getattr(self._local, "scope", None)
        if scope is not None:
            self._recheck_scope(scope)

    def snapshot(self, generation: BootstrapCloseGeneration | None = None) -> MappingProxyType:
        with self._condition:
            if generation is not None:
                self._validate_locked(generation, None)
            return MappingProxyType({
                "active_bootstrap_calls": self._counts["BOOTSTRAP"],
                "active_application_write_scopes": self._counts["APPLICATION"],
                "active_workbench_scopes": self._counts["WORKBENCH"],
                "generation": self._generation.generation if self._generation else None,
                "close_id": self._generation.close_id if self._generation else None,
                "closed": self._closed,
            })

    def wait_for_quiescence(self, deadline: CloseDeadline, generation: BootstrapCloseGeneration) -> bool:
        self.validate_bounded_capabilities(generation, deadline)
        with self._condition:
            while sum(self._counts.values()):
                remaining = deadline.remaining_seconds()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return True

    def wait_for_external_quiescence(self, deadline: CloseDeadline, generation: BootstrapCloseGeneration) -> bool:
        self.validate_bounded_capabilities(generation, deadline)
        with self._condition:
            while any(
                count for (_owner, operation), count in self._operations.items()
                if operation not in self._CLOSE_OPERATIONS
            ):
                remaining = deadline.remaining_seconds()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return True

    def mark_finished(self, generation: BootstrapCloseGeneration) -> None:
        with self._condition:
            self._validate_locked(generation, None)
            if sum(self._counts.values()):
                raise PaperCloseError("BOOTSTRAP_CALLS_ACTIVE")
            self._closed = True
            self._condition.notify_all()


@dataclass(frozen=True)
class ResourceCloseAction:
    action_id: str
    retry_class: str
    closer: Callable[[], None]


class ResourceCloseCursor:
    """A serialized, resumable cursor over exact original cleanup callbacks."""

    def __init__(self, closers: tuple[Callable[[], None], ...], *, admission: PaperCloseAdmission | None = None):
        if type(closers) is not tuple or any(not callable(item) for item in closers):
            raise PaperCloseError("PAPER_RESOURCE_CLOSE_ACTIONS_INVALID")
        self._closers = closers
        self._admission = admission
        self._id = str(uuid4())
        self._condition = threading.Condition(threading.Lock())
        self._index = 0
        self._state = "READY" if closers else "COMPLETE"
        self._reason = None
        self._worker: threading.Thread | None = None
        self._worker_index: int | None = None
        self._worker_done = False
        self._worker_retryable = False
        self._worker_result = None
        self._worker_error = None
        self._lease = None
        self._wrappers = tuple(self._make_wrapper(i) for i in range(len(closers)))

    @property
    def compatibility_closers(self) -> tuple[Callable[[], None], ...]:
        return self._wrappers

    def bind_profile_lease(self, lease) -> None:
        from aq_next.persistence.profile_lease import ProfileLease

        if type(lease) is not ProfileLease:
            raise PaperCloseError("PAPER_RESOURCE_CLOSE_LEASE_MISMATCH")
        with self._condition:
            if self._lease is not None and self._lease is not lease:
                raise PaperCloseError("PAPER_RESOURCE_CLOSE_LEASE_MISMATCH")
            self._lease = lease

    def bind_admission(self, admission: PaperCloseAdmission) -> None:
        if type(admission) is not PaperCloseAdmission:
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
        with self._condition:
            if self._admission is not None and self._admission is not admission:
                raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
            self._admission = admission

    def _make_wrapper(self, index: int):
        def wrapper():
            self._advance_compat(index)
            return None
        return wrapper

    def _advance_compat(self, expected_index: int) -> None:
        admission = self._admission
        if admission is not None:
            with admission.enter("BOOTSTRAP", "RESOURCE_CLOSE_COMPAT") as scope:
                scope.recheck()
                self._advance_compat_admitted(expected_index)
            return
        self._advance_compat_admitted(expected_index)

    def _advance_compat_admitted(self, expected_index: int) -> None:
        with self._condition:
            if expected_index < self._index:
                return
            if expected_index > self._index:
                raise PaperCloseError("PAPER_RESOURCE_CLOSE_ORDER")
        self._advance_legacy(one_action=True)

    def status(self, *, close_generation: BootstrapCloseGeneration | None = None) -> ResourceCloseStatus:
        with self._condition:
            if close_generation is not None:
                if self._admission is None:
                    raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
                self._admission.validate_capabilities(close_generation)
            return self._status_locked()

    def _status_locked(self) -> ResourceCloseStatus:
        action_id = None
        if self._worker_index is not None and self._worker is not None and self._worker.is_alive():
            action_id = f"RESOURCE_ACTION_{self._worker_index:04d}"
        return ResourceCloseStatus(
            schema="AQN-PAPER-RESOURCE-CLOSE/1",
            cursor_id=self._id,
            state=self._state,
            next_action_index=self._index,
            action_count=len(self._closers),
            active_action_id=action_id,
            reason_code=self._reason,
        )

    def advance_bounded(self, *, close_generation: BootstrapCloseGeneration, deadline: CloseDeadline) -> ResourceCloseStatus:
        admission = self._admission
        if admission is None:
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
        admission.validate_bounded_capabilities(close_generation, deadline)
        return self._advance_with_deadline(close_generation, deadline, close_all=False)

    def close_all_bounded(self, *, close_generation: BootstrapCloseGeneration, deadline: CloseDeadline) -> ResourceCloseStatus:
        admission = self._admission
        if admission is None:
            raise PaperCloseError("PAPER_CLOSE_CAPABILITY_INVALID")
        admission.validate_bounded_capabilities(close_generation, deadline)
        return self._advance_with_deadline(close_generation, deadline, close_all=True)

    def close_all_compat(self) -> ResourceCloseStatus:
        """Synchronous zero-argument compatibility path over this same cursor."""
        admission = self._admission
        if admission is not None:
            with admission.enter("BOOTSTRAP", "RESOURCE_CLOSE_COMPAT") as scope:
                scope.recheck()
                return self._close_all_compat_admitted()
        return self._close_all_compat_admitted()

    def _close_all_compat_admitted(self) -> ResourceCloseStatus:
        while True:
            with self._condition:
                if self._state == "COMPLETE":
                    return self._status_locked()
                if self._state == "OUTCOME_UNKNOWN":
                    raise PaperCloseError("PAPER_RESOURCE_CLOSE_OUTCOME_UNKNOWN")
                if self._index >= len(self._closers):
                    self._state = "COMPLETE"
                    self._reason = None
                    return self._status_locked()
            self._advance_legacy()

    def _advance_with_deadline(self, generation, deadline, *, close_all: bool) -> ResourceCloseStatus:
        while True:
            with self._condition:
                if self._worker is threading.current_thread():
                    raise PaperCloseError("PAPER_RESOURCE_CLOSE_REENTRANT")
                if self._state in {"OUTCOME_UNKNOWN", "COMPLETE"}:
                    return self._status_locked()
                if self._worker is not None and self._worker.is_alive():
                    worker = self._worker
                else:
                    if self._worker is not None and self._worker_done:
                        self._collect_worker_locked()
                        if self._state in {"OUTCOME_UNKNOWN", "RETRYABLE", "COMPLETE"}:
                            status = self._status_locked()
                            if self._state != "RETRYABLE" or not close_all:
                                return status
                    if self._index >= len(self._closers):
                        self._state = "COMPLETE"
                        self._reason = None
                        return self._status_locked()
                    if deadline.remaining_seconds() <= 0:
                        self._state = "READY" if self._state != "RETRYABLE" else "RETRYABLE"
                        self._reason = "CLOSE_DEADLINE"
                        return self._status_locked()
                    if self._state == "OUTCOME_UNKNOWN":
                        return self._status_locked()
                    worker = self._start_worker_locked(generation, deadline)
            remaining = deadline.remaining_seconds()
            if remaining <= 0:
                with self._condition:
                    self._state = "RUNNING" if worker.is_alive() else self._state
                    self._reason = "CLOSE_DEADLINE"
                    return self._status_locked()
            worker.join(timeout=remaining)
            with self._condition:
                if worker.is_alive():
                    self._state = "RUNNING"
                    self._reason = "CLOSE_DEADLINE"
                    return self._status_locked()
                self._collect_worker_locked()
                status = self._status_locked()
                if self._state in {"OUTCOME_UNKNOWN", "RETRYABLE"}:
                    return status
                if not close_all:
                    return status
                if deadline.remaining_seconds() <= 0 and self._index < len(self._closers):
                    self._reason = "CLOSE_DEADLINE"
                    return self._status_locked()

    def _start_worker_locked(self, generation, deadline):
        if self._worker is not None and self._worker.is_alive():
            return self._worker
        if self._state == "RETRYABLE":
            # The exact same capability action is the only production action
            # which can reach this branch; classification is recomputed below.
            pass
        index = self._index
        closer = self._closers[index]
        retryable = _is_exact_local_llama_close(closer)
        self._worker_index = index
        self._worker_done = False
        self._worker_retryable = retryable
        self._worker_error = None
        self._worker_result = None
        self._state = "RUNNING"
        self._reason = None

        def run():
            ran_callback = False
            try:
                admission = self._admission
                if admission is not None:
                    with admission.enter("BOOTSTRAP", "RESOURCE_CLOSE", close_generation=generation) as scope:
                        scope.recheck()
                        lease = self._lease
                        if lease is None:
                            ran_callback = True
                            result = closer()
                        else:
                            with lease.operation():
                                ran_callback = True
                                result = closer()
                else:
                    lease = self._lease
                    if lease is None:
                        ran_callback = True
                        result = closer()
                    else:
                        with lease.operation():
                            ran_callback = True
                            result = closer()
                with self._condition:
                    self._worker_result = (result, ran_callback)
            except BaseException as exc:
                with self._condition:
                    self._worker_error = (_lease_busy_code(exc), ran_callback, type(exc).__name__)
            finally:
                with self._condition:
                    self._worker_done = True
                    self._condition.notify_all()

        worker = threading.Thread(target=run, name=f"paper-close-{self._id[:8]}-{index}", daemon=True)
        self._worker = worker
        worker.start()
        return worker

    def _collect_worker_locked(self) -> None:
        if not self._worker_done:
            return
        if self._worker_error is not None:
            code, ran_callback, _error_type = self._worker_error
            if code in {"PROFILE_SNAPSHOT_BUSY", "PROFILE_LEASE_CLOSE_BUSY"} and not ran_callback:
                self._state = "RETRYABLE"
                self._reason = code
            elif self._worker_retryable:
                self._state = "RETRYABLE"
                self._reason = "ACTION_FAILED"
            else:
                self._state = "OUTCOME_UNKNOWN"
                self._reason = "ACTION_FAILED_UNCLASSIFIED"
            self._worker = None
            self._worker_done = False
            return
        result, _ran_callback = self._worker_result
        self._worker = None
        self._worker_done = False
        self._worker_error = None
        if result is not None:
            self._state = "OUTCOME_UNKNOWN"
            self._reason = "CLOSER_RESULT_INVALID"
            return
        self._index += 1
        self._state = "COMPLETE" if self._index == len(self._closers) else "READY"
        self._reason = None

    def _advance_legacy(self, *, one_action: bool = False) -> None:
        # Historical zero-argument close remains synchronous. It shares the
        # action worker/cursor and never resets a bounded deadline.
        starting_index = self._index
        while True:
            with self._condition:
                if one_action and self._index > starting_index:
                    return
                if self._state == "COMPLETE":
                    return
                if self._state == "OUTCOME_UNKNOWN":
                    raise PaperCloseError("PAPER_RESOURCE_CLOSE_OUTCOME_UNKNOWN")
                if self._worker is not None and self._worker.is_alive():
                    worker = self._worker
                else:
                    if self._worker is not None and self._worker_done:
                        self._collect_worker_locked()
                        if self._state == "COMPLETE" or (one_action and self._index > starting_index):
                            continue
                        if self._state == "OUTCOME_UNKNOWN":
                            raise PaperCloseError("PAPER_RESOURCE_CLOSE_OUTCOME_UNKNOWN")
                        if self._state == "RETRYABLE":
                            # Retry only when the exact local capability was
                            # reviewed as resumable, or Lease admission failed
                            # before invoking any callback.
                            if (not self._worker_retryable
                                    and self._reason not in {"PROFILE_SNAPSHOT_BUSY", "PROFILE_LEASE_CLOSE_BUSY"}):
                                raise PaperCloseError("PAPER_RESOURCE_CLOSE_ACTION_FAILED")
                            raise PaperCloseError("PAPER_RESOURCE_CLOSE_ACTION_FAILED")
                        elif self._state == "READY":
                            if one_action and self._index > starting_index:
                                return
                            continue
                    generation = None
                    deadline = None
                    worker = self._start_legacy_worker_locked(generation, deadline)
            if worker is threading.current_thread():
                raise PaperCloseError("PAPER_RESOURCE_CLOSE_REENTRANT")
            worker.join()

    def _start_legacy_worker_locked(self, generation, deadline):
        del generation, deadline
        if self._worker is not None and self._worker.is_alive():
            return self._worker
        index = self._index
        closer = self._closers[index]
        retryable = _is_exact_local_llama_close(closer)
        self._worker_index = index
        self._worker_done = False
        self._worker_retryable = retryable
        self._worker_error = None
        self._worker_result = None
        self._state = "RUNNING"

        def run():
            ran_callback = False
            try:
                lease = self._lease
                if lease is None:
                    ran_callback = True
                    result = closer()
                else:
                    with lease.operation():
                        ran_callback = True
                        result = closer()
                with self._condition:
                    self._worker_result = (result, ran_callback)
            except BaseException as exc:
                with self._condition:
                    self._worker_error = (_lease_busy_code(exc), ran_callback, type(exc).__name__)
            finally:
                with self._condition:
                    self._worker_done = True
                    self._condition.notify_all()

        worker = threading.Thread(target=run, name=f"paper-close-legacy-{self._id[:8]}-{index}", daemon=True)
        self._worker = worker
        worker.start()
        return worker


def _lease_busy_code(exc: BaseException) -> str | None:
    code = getattr(exc, "code", None)
    if code in {"PROFILE_SNAPSHOT_BUSY", "PROFILE_LEASE_CLOSE_BUSY"}:
        return code
    return None


def _is_exact_local_llama_close(closer: object) -> bool:
    try:
        from aq_next.providers.local_llama import LocalLlamaProcessCapability
        if not callable(closer):
            return False
        owner = getattr(closer, "__self__", None)
        function = getattr(closer, "__func__", None)
        if type(owner) is not LocalLlamaProcessCapability or function is not LocalLlamaProcessCapability.close:
            return False
        owner._issuance_record()
        return True
    except Exception:
        return False


__all__ = [
    "BootstrapCloseAttempt",
    "BootstrapCloseGeneration",
    "CloseDeadline",
    "CloseCapabilityError",
    "PaperApplicationCloseProgress",
    "PaperCloseAdmission",
    "PaperCloseError",
    "PaperCloseScope",
    "ResourceCloseAction",
    "ResourceCloseCursor",
    "ResourceCloseStatus",
    "WorkbenchDrainStatus",
]
