"""Optional, explicitly issued Host exit lifecycle for the local Paper UI.

This module does not start an application or acquire a profile.  The desktop
builder issues an owner only for an already-issued BootstrapApplication and
its exact ProfileLease, then binds that owner to the Backend it creates.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import threading
import time
import uuid
import weakref
from typing import Any


_HOST_OWNER_ISSUER = object()
_BACKEND_BINDER = object()
_OWNERS_LOCK = threading.RLock()
_OWNERS: dict[int, weakref.ReferenceType["HostExitOwner"]] = {}

_HOST_ROUTES = {
    ("GET", "/api/host-exit/status"),
    ("POST", "/api/host-exit/request"),
    ("POST", "/api/host-exit/retry"),
    ("POST", "/api/host-exit/cancel"),
    ("POST", "/api/host-exit/confirm"),
}
_TRANSFER_ROUTES = {
    ("GET", "/api/profile-backup/transfer/status"),
    ("POST", "/api/profile-backup/transfer/prepare"),
    ("POST", "/api/profile-backup/transfer/export"),
}
_REMEDIATION_ROUTES = {
    ("POST", "/api/workbench/pause"),
    ("POST", "/api/workbench/stop"),
}
# Only explicit, package-owned read-only resources remain available after the
# profile fence.  js/state.js is intentionally absent because it injects
# persisted display preferences from the profile.
_STATIC_SAFE_GET = frozenset({
    "/", "/index.html", "/workbench", "/workbench.html", "/workbench.js",
    "/workbench.css", "/ui", "/ui/", "/ui/index.html", "/ui/terminal.html",
    "/ui/data.html", "/ui/research.html", "/ui/simulation.html",
    "/ui/history.html", "/ui/settings.html", "/ui/app.js", "/styles.css",
    "/app.js", "/data.html", "/research.html", "/simulation.html",
    "/history.html", "/settings.html", "/health",
    "/design-system/base.css", "/design-system/dark.css",
    "/design-system/light.css", "/design-system/components.css",
    "/design-system/event-stream.css", "/design-system/risk.css",
    "/design-system/single-page.css", "/design-system/tokens.css",
    # The migration panel can recover its receipt after a reload while the
    # original profile remains fenced. These modules contain only static code;
    # the entry module receives the ordinary CSRF preamble from the HTTP host.
    "/js/pages/profile-backup.js", "/js/backup-schedule.js", "/js/api.js",
    "/js/terminal/command.js", "/js/terminal/listing-age-control.js",
    "/js/terminal/format.js",
})

_HOST_STATES = frozenset({
    "OPEN", "PREPARING", "BLOCKED_PRECONDITION", "BUSY",
    "READY_FOR_HOST_EXIT", "HTTP_DRAINING", "CLOSED",
})
_HOST_PHASES = frozenset({
    "IDLE", "PRECONDITION", "ROUTE_FENCE", "BOOTSTRAP_DRAIN",
    "LEASE_DRAIN", "LEASE_RELEASE", "BOOTSTRAP_FINISH",
    "HTTP_REPLY_PENDING", "HTTP_DRAIN", "CLOSED",
})
_LEASE_STATES = frozenset({
    "NOT_STARTED", "BUSY", "READY_TO_RELEASE", "RELEASE_UNCERTAIN", "RELEASED",
})
_ROUTE_STATES = frozenset({"OPEN", "FENCED", "HTTP_DRAINING", "DRAINED"})


_HOST_SERVICE_CLOSE_ERRORS = frozenset({
    "HOST_NOTIFICATION_WORKER_ACTIVE",
    "HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE",
    "HOST_SERVICES_OPERATION_ACTIVE",
    "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE",
    "ACCOUNT_REVIEW_SCHEDULE_LOOP_ACTIVE",
    "ACCOUNT_REVIEW_RESEARCH_ACTIVE",
    "ACCOUNT_REVIEW_SCHEDULE_CLOSE_UNCONFIRMED",
    "PROFILE_BACKUP_SCHEDULE_WORKER_ACTIVE",
    "PROFILE_BACKUP_CAPTURE_ACTIVE",
    "PROFILE_BACKUP_SCHEDULE_CLOSE_UNCONFIRMED",
    "STRATEGY_SUMMARY_SCHEDULE_WORKER_ACTIVE",
    "STRATEGY_SUMMARY_SCHEDULE_CLOSE_UNCONFIRMED",
    "WINDOWS_HOST_SERVICE_CLOSE_UNCONFIRMED",
})


class HostExitError(RuntimeError):
    """Stable public error code; no OS text or private capability is exposed."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class _Deadline:
    expires_at: float

    @classmethod
    def from_timeout(cls, value: object) -> "_Deadline":
        if type(value) not in {int, float}:
            raise HostExitError("PAPER_HOST_EXIT_TIMEOUT_INVALID")
        try:
            seconds = float(value)
        except (TypeError, ValueError, OverflowError):
            raise HostExitError("PAPER_HOST_EXIT_TIMEOUT_INVALID") from None
        if not math.isfinite(seconds) or seconds <= 0.0 or seconds > 60.0:
            raise HostExitError("PAPER_HOST_EXIT_TIMEOUT_INVALID")
        return cls(time.monotonic() + seconds)

    def remaining(self) -> float:
        return max(0.0, self.expires_at - time.monotonic())


def _canonical_close_id(value: object) -> str:
    if type(value) is not str:
        raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_INVALID")
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError):
        raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_INVALID") from None
    if str(parsed) != value or value.lower() != value:
        raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_INVALID")
    return value


def _issued_bootstrap_and_lease(bootstrap: object, lease: object) -> tuple[Any, Any]:
    from aq_next.paper_bootstrap import BootstrapApplication, require_issued_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    if type(bootstrap) is not BootstrapApplication or type(lease) is not ProfileLease:
        raise HostExitError("PAPER_HOST_EXIT_OWNER_BINDING_INVALID")
    try:
        require_issued_bootstrap_application(bootstrap)
        lease.assert_owner()
        bootstrap_root = bootstrap.profile_dir.expanduser().absolute().resolve(strict=True)
        lease_root = lease.profile_root.expanduser().absolute().resolve(strict=True)
    except Exception:
        raise HostExitError("PAPER_HOST_EXIT_OWNER_BINDING_INVALID") from None
    if bootstrap._profile_lease is not lease or bootstrap_root != lease_root:
        raise HostExitError("PAPER_HOST_EXIT_OWNER_BINDING_INVALID")
    return bootstrap, lease


def _register_owner(owner: "HostExitOwner") -> None:
    identity = id(owner)

    def discard(reference, *, identity=identity):
        with _OWNERS_LOCK:
            if _OWNERS.get(identity) is reference:
                _OWNERS.pop(identity, None)

    with _OWNERS_LOCK:
        _OWNERS[identity] = weakref.ref(owner, discard)


def is_issued_host_exit_owner(owner: object) -> bool:
    if type(owner) is not HostExitOwner:
        return False
    with _OWNERS_LOCK:
        reference = _OWNERS.get(id(owner))
        return reference is not None and reference() is owner


def _issue_host_exit_owner(bootstrap: object, lease: object, *, _issuer: object) -> "HostExitOwner":
    if _issuer is not _HOST_OWNER_ISSUER:
        raise HostExitError("PAPER_HOST_EXIT_OWNER_BINDING_INVALID")
    bootstrap, lease = _issued_bootstrap_and_lease(bootstrap, lease)
    owner = HostExitOwner(bootstrap, lease, _issuer=_HOST_OWNER_ISSUER)
    _register_owner(owner)
    return owner


class HostExitOwner:
    """One immutable authority binding and one close operation per Host."""

    def __init__(self, bootstrap: object, lease: object, *, _issuer: object):
        if _issuer is not _HOST_OWNER_ISSUER:
            raise HostExitError("PAPER_HOST_EXIT_OWNER_BINDING_INVALID")
        bootstrap, lease = _issued_bootstrap_and_lease(bootstrap, lease)
        self._bootstrap = bootstrap
        self._lease = lease
        self._host_preferences_service = None
        self._sandbox_notification_stop = threading.Event()
        self._sandbox_notification_worker: threading.Thread | None = None
        self._host_services_close_status = None
        self._transfer_hold = False
        self._backend = None
        self._server = None
        self._serve_thread = None
        self._guard = threading.RLock()
        self._changed = threading.Condition(self._guard)
        self._state = "OPEN"
        self._phase = "IDLE"
        self._reason = None
        self._route_state = "OPEN"
        self._close_id: str | None = None
        self._deadline: _Deadline | None = None
        self._host_worker: threading.Thread | None = None
        self._host_worker_candidate_ready = False
        self._host_worker_ended_ready = False
        self._host_call_inflight = False
        self._generation_seen = False
        self._lease_fence = False
        self._lease_ticket = None
        self._lease_state = "NOT_STARTED"
        self._bootstrap_status = None
        self._handler_roles: dict[threading.Thread, str] = {}
        self._confirm_thread: threading.Thread | None = None
        self._confirm_flushed: set[threading.Thread] = set()
        self._http_worker: threading.Thread | None = None
        self._http_workers: list[threading.Thread] = []
        self._http_deadline: _Deadline | None = None
        self._http_confirm_authorized = False
        self._http_waiting_retry = False
        self._http_shutdown_started = False
        self._http_shutdown_done = False
        self._http_server_close_started = False
        self._http_server_close_done = False
        self._http_closed_candidate = False
        self._http_failure = None
        self._closed_observed = False

    def bind_host_preferences(self, service: object) -> None:
        """Bind nonfinancial settings to this exact existing host owner."""
        from aq_next.paper_background_host import BackgroundHostPreferences

        if (not is_issued_host_exit_owner(self)
                or type(service) is not BackgroundHostPreferences
                or not service.matches(self._bootstrap, self._lease)):
            raise HostExitError("PAPER_HOST_PREFERENCES_OWNER_BINDING_INVALID")
        with self._guard:
            if self._host_preferences_service is not None:
                raise HostExitError("PAPER_HOST_PREFERENCES_OWNER_ALREADY_BOUND")
            self._host_preferences_service = service
            worker = threading.Thread(
                target=self._poll_sandbox_notifications, args=(service,),
                name="aqn-background-host-notification-sandbox", daemon=True,
            )
            worker.start()
            self._sandbox_notification_worker = worker

    def _poll_sandbox_notifications(self, service) -> None:
        from aq_next.notification_sources import sandbox_notification_events
        from aq_next.notifications import AccountNotificationCenter

        fallback = None
        while not self._sandbox_notification_stop.wait(3.0) and not service._stop.is_set():
            try:
                setup = self._bootstrap.account_setup()
                account = setup["account"]
                initialized = setup["status"] == "INITIALIZED"
                account_id = account["account_id"] if initialized else "sandbox-default"
                with self._lease.operation():
                    events = sandbox_notification_events(self._lease.profile_root, account_id)
                    if not events and (initialized or fallback is None):
                        continue
                    if initialized:
                        center = service._ensure_notification_center()
                        if service._notification_center_account_id != account_id:
                            continue
                    elif setup["status"] == "NOT_INITIALIZED" and (events or fallback is not None):
                        if fallback is None:
                            fallback = AccountNotificationCenter(self._lease.profile_root, self._lease, account_id)
                        center = fallback
                    else:
                        continue
                    if center is None or self._sandbox_notification_stop.is_set():
                        continue
                    enabled = service._store.read()["desired"]["windows_notifications"]
                    if events:
                        center.ingest_source_notifications(events, now=service._notification_now(),
                                                           windows_enabled=enabled)
                if center is fallback and not self._sandbox_notification_stop.is_set():
                    # The existing delivery loop owns the initialized Paper
                    # center. It cannot claim the opt-in preassembly sandbox.
                    service._dispatch_notification_items(center, enabled)
            except (OSError, ValueError, RuntimeError, KeyError, TypeError):
                # The account can be reset, initialized or fenced between
                # polls. Re-read its issuing owner on the next poll.
                continue

    @property
    def host_preferences_service(self):
        with self._guard:
            return self._host_preferences_service

    def host_preferences_status(self) -> dict[str, Any]:
        with self._guard:
            service = self._host_preferences_service
        if service is None:
            raise HostExitError("PAPER_HOST_PREFERENCES_UNAVAILABLE")
        return service.status()

    def update_host_preferences(self, payload: object) -> dict[str, Any]:
        with self._guard:
            service = self._host_preferences_service
        if service is None:
            raise HostExitError("PAPER_HOST_PREFERENCES_UNAVAILABLE")
        return service.update(payload)

    def _bind_backend(self, backend: object, *, _binder: object) -> None:
        if _binder is not _BACKEND_BINDER or not is_issued_host_exit_owner(self):
            raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")
        from aq_next.desktop import Backend, DrainingHTTPServer
        from aq_next.web import Handler

        if type(backend) is not Backend or type(backend.server) is not DrainingHTTPServer:
            raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")
        if getattr(backend, "_host_exit_owner", None) is not self:
            raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")
        if type(backend.thread) is not threading.Thread or backend.thread.ident is not None:
            raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")
        handler = backend.server.RequestHandlerClass
        if (not isinstance(handler, type) or not issubclass(handler, Handler)
                or getattr(handler, "_aqn_host_exit_owner", None) is not self
                or getattr(handler, "_aqn_bootstrap", None) is not self._bootstrap):
            raise HostExitError("PAPER_HOST_EXIT_BACKEND_BINDING_INVALID")
        with self._guard:
            if self._backend is not None or self._server is not None or self._serve_thread is not None:
                raise HostExitError("PAPER_HOST_EXIT_BACKEND_ALREADY_BOUND")
            self._backend, self._server, self._serve_thread = backend, backend.server, backend.thread

    def _verify_backend(self, server: object | None = None) -> bool:
        if not is_issued_host_exit_owner(self):
            return False
        with self._guard:
            return (
                self._backend is not None
                and getattr(self._backend, "_host_exit_owner", None) is self
                and self._server is self._backend.server
                and self._serve_thread is self._backend.thread
                and getattr(self._server.RequestHandlerClass, "_aqn_host_exit_owner", None) is self
                and (server is None or server is self._server)
            )

    @property
    def bootstrap(self):
        return self._bootstrap if is_issued_host_exit_owner(self) else None

    def matches_bootstrap(self, bootstrap: object, lease: object) -> bool:
        return bool(
            is_issued_host_exit_owner(self)
            and bootstrap is self._bootstrap
            and lease is self._lease
            and getattr(bootstrap, "_profile_lease", None) is lease
        )

    def register_handler(self, thread: threading.Thread) -> None:
        if type(thread) is not threading.Thread or not self._verify_backend():
            return
        with self._guard:
            self._handler_roles.setdefault(thread, "UNCLASSIFIED")

    def handler_finished(self, thread: threading.Thread) -> None:
        if type(thread) is not threading.Thread:
            return
        start_http = None
        with self._guard:
            role = self._handler_roles.get(thread)
            if (role == "CONFIRM" and thread is self._confirm_thread
                    and self._http_confirm_authorized):
                self._http_confirm_authorized = False
                deadline = self._http_deadline
                if thread in self._confirm_flushed and deadline is not None:
                    if deadline.remaining() <= 0.0:
                        self._http_waiting_retry = True
                        self._reason = "PAPER_HOST_EXIT_TIMEOUT"
                        self._phase = "HTTP_DRAIN"
                        self._changed.notify_all()
                        return
                    prior_worker = self._http_worker
                    prior_worker_unstarted = (
                        prior_worker is not None
                        and prior_worker.ident is None
                        and not prior_worker.is_alive()
                        and self._http_failure == "PAPER_HTTP_DRAIN_WORKER_UNAVAILABLE"
                    )
                    if (prior_worker is not None
                            and (prior_worker.ident is None or prior_worker.is_alive())
                            and not prior_worker_unstarted):
                        self._http_waiting_retry = True
                        self._reason = "PAPER_HOST_EXIT_TIMEOUT"
                        self._phase = "HTTP_DRAIN"
                        self._changed.notify_all()
                        return
                    if prior_worker_unstarted:
                        self._http_worker = None
                        self._http_workers = [item for item in self._http_workers if item is not prior_worker]
                    worker = threading.Thread(
                        target=self._run_http_drain,
                        args=(thread,),
                        name=f"aqn-host-http-drain-{(self._close_id or '')[:8]}",
                        daemon=True,
                    )
                    worker._aqn_http_exit_deadline = deadline
                    self._http_worker = worker
                    self._http_workers.append(worker)
                    start_http = worker
                else:
                    self._http_waiting_retry = True
                    self._reason = "PAPER_HTTP_CONFIRM_UNFLUSHED"
                    self._phase = "HTTP_REPLY_PENDING"
            self._changed.notify_all()
        if start_http is not None:
            try:
                start_http.start()
            except BaseException:
                with self._guard:
                    if self._http_worker is start_http:
                        self._http_worker = None
                    self._http_workers = [item for item in self._http_workers if item is not start_http]
                    self._http_failure = "PAPER_HTTP_DRAIN_WORKER_UNAVAILABLE"
                    self._reason = self._http_failure
                    self._state = "HTTP_DRAINING"
                    self._phase = "HTTP_DRAIN"
                    self._changed.notify_all()

    def _register_route(self, thread: threading.Thread, method: str, path: str, server: object) -> tuple[bool, str]:
        if not self._verify_backend(server):
            return False, "PAPER_HOST_OWNER_UNAVAILABLE"
        key = (method, path)
        static_safe = method == "GET" and path in _STATIC_SAFE_GET
        host_route = key in _HOST_ROUTES or key in _TRANSFER_ROUTES
        with self._guard:
            if self._route_state == "OPEN":
                role = "HOST" if host_route else "PROFILE"
                self._handler_roles[thread] = role
                return True, role
            if self._route_state in {"FENCED", "HTTP_DRAINING"}:
                if host_route or static_safe:
                    role = "HOST"
                    if (method, path) == ("POST", "/api/host-exit/confirm"):
                        role = "CONFIRM"
                    self._handler_roles[thread] = role
                    return True, role
                if (self._route_state == "FENCED" and self._generation_seen
                        and not self._lease_fence and key in _REMEDIATION_ROUTES):
                    self._handler_roles[thread] = "PROFILE"
                    return True, "PROFILE"
            self._handler_roles[thread] = "DENIED"
            return False, "PAPER_HOST_EXIT_FENCED"

    def _actual_request_threads(self) -> tuple[threading.Thread, ...] | None:
        with self._guard:
            server = self._server
        if server is None:
            return ()
        try:
            threads = server.actual_request_threads()
            if type(threads) is not tuple:
                return None
            observed = []
            for thread in threads:
                if type(thread) is not threading.Thread:
                    return None
                if thread.is_alive() or thread.ident is None:
                    observed.append(thread)
            return tuple(observed)
        except Exception:
            return None

    def _handler_snapshot(self) -> tuple[tuple[threading.Thread, str], ...] | None:
        actual = self._actual_request_threads()
        if actual is None:
            return None
        with self._guard:
            actual_set = set(actual)
            for thread in actual:
                self._handler_roles.setdefault(thread, "UNCLASSIFIED")
            live = tuple(
                (thread, self._handler_roles.get(thread, "UNCLASSIFIED"))
                for thread in actual
            )
            for thread in tuple(self._handler_roles):
                if thread not in actual_set and not thread.is_alive():
                    self._handler_roles.pop(thread, None)
                elif thread not in actual_set:
                    # A role record with a live thread missing from the server's
                    # exact enumeration is an unknown handler, never proof of zero.
                    return None
            return live

    def _counts(self) -> tuple[int | None, int | None]:
        snapshot = self._handler_snapshot()
        if snapshot is None:
            return None, None
        return sum(role in {"PROFILE", "UNCLASSIFIED"} for _thread, role in snapshot), len(snapshot)

    def _join_profile_handlers(self, deadline: _Deadline) -> bool:
        while deadline.remaining() > 0:
            snapshot = self._handler_snapshot()
            if snapshot is None:
                return False
            pending = [thread for thread, role in snapshot if role in {"PROFILE", "UNCLASSIFIED"}]
            if not pending:
                return True
            for thread in pending:
                remaining = deadline.remaining()
                if remaining <= 0:
                    break
                # Reclassification as a Host route can race a just-accepted
                # request. Join only in small slices and recheck its role.
                role = None
                with self._guard:
                    role = self._handler_roles.get(thread, "UNCLASSIFIED")
                if role not in {"PROFILE", "UNCLASSIFIED"}:
                    continue
                if thread is threading.current_thread():
                    return False
                if thread.ident is None:
                    time.sleep(min(remaining, 0.01))
                    continue
                thread.join(timeout=min(remaining, 0.05))
        snapshot = self._handler_snapshot()
        return snapshot is not None and not any(role in {"PROFILE", "UNCLASSIFIED"} for _thread, role in snapshot)

    def _set(self, *, state: str | None = None, phase: str | None = None,
             reason: str | None = None, lease_state: str | None = None) -> None:
        with self._guard:
            if state is not None and state in _HOST_STATES:
                self._state = state
            if phase is not None and phase in _HOST_PHASES:
                self._phase = phase
            if reason is not None:
                self._reason = reason
            elif phase is not None:
                self._reason = None
            if lease_state in _LEASE_STATES:
                self._lease_state = lease_state
            self._changed.notify_all()

    def _start_host_worker(self, close_id: str, deadline: _Deadline) -> None:
        with self._guard:
            existing = self._host_worker
            if existing is not None and existing.is_alive():
                return
            self._close_id = close_id
            self._deadline = deadline
            self._state = "PREPARING"
            self._phase = "ROUTE_FENCE"
            self._reason = None
            self._route_state = "FENCED"
            self._host_worker_ended_ready = False
            self._host_worker_candidate_ready = False
            self._host_call_inflight = True
            worker = threading.Thread(
                target=self._run_host_exit,
                args=(close_id, deadline),
                name=f"aqn-host-exit-{close_id[:8]}",
                daemon=True,
            )
            self._host_worker = worker
            try:
                worker.start()
            except BaseException:
                self._host_call_inflight = False
                self._state = "BUSY"
                self._phase = "PRECONDITION"
                self._reason = "PAPER_HOST_EXIT_WORKER_UNAVAILABLE"
                raise HostExitError("PAPER_HOST_EXIT_WORKER_UNAVAILABLE") from None

    def _join_host_caller(self, deadline: _Deadline) -> None:
        with self._guard:
            worker = self._host_worker
        if worker is not None and worker is not threading.current_thread():
            worker.join(timeout=deadline.remaining())

    def prepare_profile_transfer(self, *, timeout_seconds: object) -> dict[str, Any]:
        """Drain the original host but retain its Lease for the final V8 cut.

        This only prepares a safe capture boundary. The original Authority
        owns durable transfer state; an ordinary explicit host exit may still
        release the Lease without completing a transfer.
        """
        with self._guard:
            if self._lease_fence or self._lease_ticket is not None:
                raise HostExitError("PROFILE_TRANSFER_SOURCE_CLOSE_UNAVAILABLE")
            close_id = self._close_id
        if close_id is None:
            result = self.request_host_exit(timeout_seconds=timeout_seconds, _for_transfer=True)
        else:
            result = self.retry_host_exit(close_id=close_id, timeout_seconds=timeout_seconds, _for_transfer=True)
        ready = (
            result.get("reason_code") == "PROFILE_TRANSFER_READY_FOR_CAPTURE"
            and result.get("host_worker_alive") is False
            and (result.get("bootstrap") or {}).get("state") == "READY_FOR_LEASE_RELEASE"
        )
        return {"status": "READY" if ready else "BUSY", "close_id": result.get("close_id"),
                "reason_code": result.get("reason_code"), "host_exit": result}

    def request_host_exit(self, *, timeout_seconds: object, _for_transfer: bool = False) -> dict[str, Any]:
        deadline = _Deadline.from_timeout(timeout_seconds)
        if not self._verify_backend():
            raise HostExitError("PAPER_HOST_EXIT_OWNER_UNAVAILABLE")
        with self._guard:
            self._transfer_hold = _for_transfer
            close_id = self._close_id
            if close_id is None:
                close_id = str(uuid.uuid4())
                # Claim the one Host operation under the same lock as the
                # empty-id check. Concurrent first requests must observe this
                # id rather than race to start competing generations.
                self._start_host_worker(close_id, deadline)
                started = True
            else:
                started = False
        if not started:
            return self.host_exit_status(close_id=close_id)
        self._join_host_caller(deadline)
        return self.host_exit_status(close_id=close_id)

    def retry_host_exit(self, *, close_id: object, timeout_seconds: object, _for_transfer: bool = False) -> dict[str, Any]:
        close_id = _canonical_close_id(close_id)
        deadline = _Deadline.from_timeout(timeout_seconds)
        if not self._verify_backend():
            raise HostExitError("PAPER_HOST_EXIT_OWNER_UNAVAILABLE")
        with self._guard:
            if self._close_id != close_id:
                raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND")
            self._transfer_hold = _for_transfer
            if self._state in {"CLOSED", "READY_FOR_HOST_EXIT"}:
                closed = True
            else:
                closed = False
            worker = self._host_worker
            if worker is not None and worker.is_alive():
                active = True
            else:
                active = False
            route_state = self._route_state
            http_worker = self._http_worker
            shutdown_started = self._http_shutdown_started
            shutdown_done = self._http_shutdown_done
            server_close_started = self._http_server_close_started
            server_close_done = self._http_server_close_done
            confirm_thread = self._confirm_thread
            confirm_flushed = confirm_thread in self._confirm_flushed if confirm_thread is not None else False
            http_worker_active = any(self._thread_pending_or_alive(item) for item in self._http_workers)
        if closed or active:
            return self.host_exit_status(close_id=close_id)
        if route_state == "HTTP_DRAINING":
            if http_worker_active:
                return self.host_exit_status(close_id=close_id)
            retrying_before_shutdown = not shutdown_started
            if retrying_before_shutdown:
                # A completed drain attempt may be retried with a fresh
                # deadline only through this explicit same-id API.  A prior
                # unflushed confirmation has no driver history and is not
                # reusable here; it needs a fresh POST confirmation instead.
                retry_ready = bool(
                    self._http_workers and self._http_waiting_retry
                    and self._reason == "PAPER_HOST_EXIT_TIMEOUT"
                    and self._http_failure is None
                )
            else:
                retry_ready = shutdown_done
            if (not retry_ready
                    or (shutdown_started and not shutdown_done)
                    or server_close_started or server_close_done
                    or type(confirm_thread) is not threading.Thread
                    or confirm_thread.is_alive() or not confirm_flushed
                    or self._http_failure not in {None, "PAPER_HOST_EXIT_TIMEOUT"}):
                return self.host_exit_status(close_id=close_id)
            start_worker = None
            with self._guard:
                if (self._close_id != close_id or self._route_state != "HTTP_DRAINING"
                        or self._http_server_close_started or self._http_server_close_done
                        or any(self._thread_pending_or_alive(item) for item in self._http_workers)
                        or self._http_failure not in {None, "PAPER_HOST_EXIT_TIMEOUT"}):
                    start_worker = None
                elif self._http_shutdown_started:
                    if self._http_shutdown_done is not True:
                        start_worker = None
                    else:
                        start_worker = threading.Thread(
                            target=self._run_http_drain,
                            args=(confirm_thread,),
                            name=f"aqn-host-http-drain-{close_id[:8]}",
                            daemon=True,
                        )
                else:
                    if (not self._http_workers or not self._http_waiting_retry
                            or self._reason != "PAPER_HOST_EXIT_TIMEOUT"):
                        start_worker = None
                    else:
                        start_worker = threading.Thread(
                            target=self._run_http_drain,
                            args=(confirm_thread,),
                            name=f"aqn-host-http-drain-{close_id[:8]}",
                            daemon=True,
                        )
                if start_worker is not None:
                    start_worker._aqn_http_exit_deadline = deadline
                    self._http_worker = start_worker
                    self._http_workers.append(start_worker)
                    self._http_deadline = deadline
                    self._http_waiting_retry = False
                    self._http_failure = None
                    self._reason = None
                    self._phase = "HTTP_DRAIN"
                    self._changed.notify_all()
            if start_worker is None:
                return self.host_exit_status(close_id=close_id)
            try:
                start_worker.start()
            except BaseException:
                with self._guard:
                    if self._http_worker is start_worker:
                        self._http_worker = None
                    self._http_workers = [item for item in self._http_workers if item is not start_worker]
                    self._http_failure = "PAPER_HTTP_DRAIN_WORKER_UNAVAILABLE"
                    self._reason = self._http_failure
                    self._changed.notify_all()
                return self.host_exit_status(close_id=close_id)
            self._join_host_caller(deadline)
            return self.host_exit_status(close_id=close_id)
        prior = self._bootstrap_attempt(close_id)
        if prior is not None and prior.close_worker_alive:
            return self.host_exit_status(close_id=close_id)
        self._start_host_worker(close_id, deadline)
        self._join_host_caller(deadline)
        return self.host_exit_status(close_id=close_id)

    def cancel_before_generation(self, *, close_id: object) -> dict[str, Any]:
        close_id = _canonical_close_id(close_id)
        with self._guard:
            if self._close_id != close_id:
                raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND")
            worker = self._host_worker
            if self._host_call_inflight or (worker is not None and worker.is_alive()):
                raise HostExitError("PAPER_HOST_EXIT_CANCEL_BUSY")
            if self._generation_seen or self._state != "BLOCKED_PRECONDITION":
                raise HostExitError("PAPER_HOST_EXIT_CANCEL_NOT_ALLOWED")
        attempt = self._bootstrap_attempt(close_id)
        if attempt is not None and getattr(attempt, "generation", None) is not None:
            raise HostExitError("PAPER_HOST_EXIT_CANCEL_GENERATION_EXISTS")
        if not self._join_profile_handlers(_Deadline(time.monotonic() + 0.25)):
            raise HostExitError("PAPER_HOST_EXIT_CANCEL_BUSY")
        with self._guard:
            if self._host_call_inflight or self._generation_seen:
                raise HostExitError("PAPER_HOST_EXIT_CANCEL_BUSY")
            self._route_state = "OPEN"
            self._state = "OPEN"
            self._phase = "IDLE"
            self._reason = None
            self._close_id = None
            self._deadline = None
            self._host_worker = None
            self._host_worker_candidate_ready = False
            self._host_worker_ended_ready = False
            self._changed.notify_all()
        return self._status_dict()

    def confirm_http_exit(self, *, close_id: object, timeout_seconds: object,
                          request_thread: threading.Thread | None = None) -> dict[str, Any]:
        close_id = _canonical_close_id(close_id)
        deadline = _Deadline.from_timeout(timeout_seconds)
        if type(request_thread) is not threading.Thread or request_thread is not threading.current_thread():
            raise HostExitError("PAPER_HOST_EXIT_CONFIRM_CONTEXT_INVALID")
        with self._guard:
            if self._close_id != close_id:
                raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND")
            if self._handler_roles.get(request_thread) != "CONFIRM":
                raise HostExitError("PAPER_HOST_EXIT_CONFIRM_CONTEXT_INVALID")
            if (self._state not in {"READY_FOR_HOST_EXIT", "HTTP_DRAINING"}
                    or self._lease_state != "RELEASED"):
                raise HostExitError("PAPER_HOST_EXIT_NOT_READY")
            if self._route_state == "HTTP_DRAINING":
                worker = self._http_worker
                prior_confirm = self._confirm_thread
                worker_active = any(self._thread_pending_or_alive(item) for item in self._http_workers)
                if (worker_active or self._thread_pending_or_alive(prior_confirm)
                        or bool(self._http_workers)
                        or self._http_shutdown_started
                        or self._http_server_close_started
                        or type(prior_confirm) is not threading.Thread
                        or self._http_failure not in {
                            None, "PAPER_HTTP_CONFIRM_UNFLUSHED", "PAPER_HOST_EXIT_TIMEOUT",
                            "PAPER_HTTP_DRAIN_WORKER_UNAVAILABLE",
                        }):
                    already_draining = True
                elif not self._http_shutdown_started and not self._http_server_close_started:
                    # A new request is a new confirmation attempt.  It is
                    # admitted only after the prior handler and any driver
                    # have physically ended and before any shutdown I/O began.
                    # Its own response must flush and its own handler must exit.
                    self._http_worker = None
                    self._http_deadline = deadline
                    self._confirm_thread = request_thread
                    self._http_confirm_authorized = True
                    self._http_waiting_retry = False
                    self._state = "HTTP_DRAINING"
                    self._phase = "HTTP_REPLY_PENDING"
                    self._reason = None
                    self._http_failure = None
                    self._changed.notify_all()
                    already_draining = False
                else:
                    already_draining = True
            else:
                already_draining = False
                if self._route_state != "FENCED":
                    raise HostExitError("PAPER_HOST_EXIT_CONFIRM_NOT_ALLOWED")
                self._route_state = "HTTP_DRAINING"
                self._state = "HTTP_DRAINING"
                self._phase = "HTTP_REPLY_PENDING"
                self._deadline = deadline
                self._http_deadline = deadline
                self._confirm_thread = request_thread
                self._http_confirm_authorized = True
                self._changed.notify_all()
            self._handler_roles[request_thread] = "CONFIRM"
        if already_draining:
            return self.host_exit_status(close_id=close_id)
        return self._status_dict(expected_close_id=close_id)

    def confirm_response_flushed(self, thread: threading.Thread) -> None:
        with self._guard:
            if (thread is self._confirm_thread and thread in self._handler_roles
                    and self._http_confirm_authorized):
                self._confirm_flushed.add(thread)

    def _run_http_drain(self, confirm_thread: threading.Thread) -> None:
        current = threading.current_thread()
        deadline = getattr(current, "_aqn_http_exit_deadline", None)
        if type(deadline) is not _Deadline or type(confirm_thread) is not threading.Thread:
            self._http_drain_waiting_retry("PAPER_HTTP_DRAIN_DEADLINE_UNKNOWN")
            return
        if confirm_thread is current:
            self._http_drain_waiting_retry("PAPER_HTTP_CONFIRM_UNVERIFIED")
            return
        if deadline.remaining() <= 0.0:
            self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
            return
        confirm_thread.join(timeout=deadline.remaining())
        if confirm_thread.is_alive():
            self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
            return
        with self._guard:
            confirm_flushed = confirm_thread in self._confirm_flushed
        if not confirm_flushed:
            self._http_drain_waiting_retry("PAPER_HTTP_CONFIRM_UNFLUSHED")
            return

        server = self._server
        if server is None:
            self._http_fail("PAPER_HOST_EXIT_BACKEND_UNAVAILABLE")
            return
        with self._guard:
            if self._http_server_close_started:
                if not self._http_server_close_done:
                    return
                return
            if self._http_shutdown_started:
                if not self._http_shutdown_done:
                    return
                shutdown_done = True
            else:
                if deadline.remaining() <= 0.0:
                    self._http_waiting_retry = True
                    self._reason = "PAPER_HOST_EXIT_TIMEOUT"
                    self._phase = "HTTP_DRAIN"
                    self._changed.notify_all()
                    return
                self._http_shutdown_started = True
                shutdown_done = False
        if not shutdown_done:
            try:
                server.shutdown()
            except Exception:
                self._http_fail("PAPER_HTTP_SHUTDOWN_UNCERTAIN")
                return
            with self._guard:
                self._http_shutdown_done = True
                self._changed.notify_all()
            if deadline.remaining() <= 0.0:
                self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                return

        try:
            serve_thread = self._serve_thread
            if serve_thread is None or type(serve_thread) is not threading.Thread:
                raise HostExitError("PAPER_HTTP_THREADS_UNKNOWN")
            remaining = deadline.remaining()
            if serve_thread is not current and serve_thread.is_alive() and remaining > 0.0:
                serve_thread.join(timeout=remaining)
            if serve_thread.ident is None or serve_thread.is_alive():
                self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                return
            if deadline.remaining() <= 0.0:
                self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                return
            while True:
                live = self._actual_request_threads()
                if live is None:
                    raise HostExitError("PAPER_HTTP_THREADS_UNKNOWN")
                if not live:
                    break
                remaining = deadline.remaining()
                if remaining <= 0.0:
                    self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                    return
                for request_thread in live:
                    if type(request_thread) is not threading.Thread:
                        raise HostExitError("PAPER_HTTP_THREADS_UNKNOWN")
                    if request_thread is current:
                        raise HostExitError("PAPER_HTTP_THREADS_UNKNOWN")
                    if request_thread.ident is not None and request_thread.is_alive():
                        remaining = deadline.remaining()
                        if remaining <= 0.0:
                            self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                            return
                        request_thread.join(timeout=min(remaining, 0.05))
                    elif request_thread.ident is None:
                        remaining = deadline.remaining()
                        if remaining <= 0.0:
                            self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                            return
                        time.sleep(min(remaining, 0.01))
                if deadline.remaining() <= 0.0:
                    self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                    return
            remaining_threads = self._actual_request_threads()
            if remaining_threads is None:
                raise HostExitError("PAPER_HTTP_THREADS_UNKNOWN")
            if remaining_threads:
                self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                return
            if deadline.remaining() <= 0.0:
                self._http_drain_waiting_retry("PAPER_HOST_EXIT_TIMEOUT")
                return
            with self._guard:
                if self._http_server_close_started:
                    return
                self._http_server_close_started = True
            try:
                server.server_close()
            except Exception:
                self._http_fail("PAPER_HTTP_SHUTDOWN_UNCERTAIN")
                return
            with self._guard:
                self._http_server_close_done = True
                self._http_closed_candidate = True
                self._route_state = "DRAINED"
                self._phase = "HTTP_DRAIN"
                self._reason = None
                self._http_waiting_retry = False
                self._changed.notify_all()
        except HostExitError as exc:
            self._http_fail(exc.code)
        except Exception:
            self._http_fail("PAPER_HTTP_SHUTDOWN_UNCERTAIN")

    @staticmethod
    def _thread_pending_or_alive(thread: object) -> bool:
        if thread is None:
            return False
        if type(thread) is not threading.Thread:
            return True
        return thread.ident is None or thread.is_alive()

    def _http_drain_waiting_retry(self, reason: str) -> None:
        with self._guard:
            self._http_waiting_retry = True
            self._http_confirm_authorized = False
            self._reason = reason
            self._phase = "HTTP_DRAIN"
            self._changed.notify_all()

    def _http_fail(self, code: str) -> None:
        with self._guard:
            self._http_failure = code
            self._http_waiting_retry = True
            self._http_confirm_authorized = False
            self._reason = code
            self._phase = "HTTP_DRAIN"
            self._changed.notify_all()

    def _bootstrap_attempt(self, close_id: str):
        with self._guard:
            if not self._generation_seen and self._bootstrap_status is None:
                return None
        try:
            attempt = self._bootstrap.close_attempt_status(close_id=close_id)
        except Exception:
            return None
        with self._guard:
            self._bootstrap_status = attempt
            if getattr(attempt, "generation", None) is not None:
                self._generation_seen = True
            return attempt

    def _run_host_exit(self, close_id: str, deadline: _Deadline) -> None:
        try:
            with self._guard:
                self._phase = "ROUTE_FENCE"
                self._state = "PREPARING"
                self._route_state = "FENCED"
                self._reason = None
            if not self._join_profile_handlers(deadline):
                self._set(state="BUSY", phase="ROUTE_FENCE", reason="PAPER_PROFILE_HANDLERS_ACTIVE")
                return
            prior = self._bootstrap_attempt(close_id)
            if prior is not None and getattr(prior, "generation", None) is not None:
                with self._guard:
                    self._generation_seen = True
                if getattr(prior, "close_worker_alive", False):
                    self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_BOOTSTRAP_WORKER_ACTIVE")
                    return
            remaining = deadline.remaining()
            if remaining <= 0:
                self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_HOST_EXIT_TIMEOUT")
                return
            with self._guard:
                self._host_call_inflight = True
                self._phase = "BOOTSTRAP_DRAIN"
                self._state = "PREPARING"
            try:
                # Explicit product exit is a request to stop accepting new
                # Paper work, not to cancel orders. Reuse the ordinary PAUSE
                # before creating the close generation; its proof is still
                # independently checked by Bootstrap. Profile transfer alone
                # is not permission to change the trading control state.
                with self._guard:
                    user_exit = not self._transfer_hold
                if (user_exit and not self._generation_seen
                        and self._bootstrap.paper_application is not None
                        and self._bootstrap._close_control_hint() is None):
                    self._bootstrap.control_paper_application(
                        command_key=f"host-exit-pause-{close_id}", action="PAUSE",
                    )
                    remaining = deadline.remaining()
                    if remaining <= 0:
                        self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_HOST_EXIT_TIMEOUT")
                        return
                attempt = self._bootstrap.begin_close_bounded(
                    close_id=close_id, timeout_seconds=remaining
                )
            finally:
                with self._guard:
                    self._host_call_inflight = False
                    self._changed.notify_all()
            with self._guard:
                self._bootstrap_status = attempt
                if getattr(attempt, "generation", None) is not None:
                    self._generation_seen = True
            if getattr(attempt, "state", None) == "BLOCKED_PRECONDITION" and getattr(attempt, "generation", None) is None:
                with self._guard:
                    self._state = "BLOCKED_PRECONDITION"
                    self._phase = "PRECONDITION"
                    self._reason = getattr(attempt, "reason_code", None) or "PAPER_USER_INTENT_UNKNOWN"
                return
            if getattr(attempt, "generation", None) is None:
                self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_BOOTSTRAP_CLOSE_UNVERIFIED")
                return
            if getattr(attempt, "close_worker_alive", False):
                self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_BOOTSTRAP_WORKER_ACTIVE")
                return
            attempt = self._bootstrap_attempt(close_id)
            if attempt is None or getattr(attempt, "state", None) != "READY_FOR_LEASE_RELEASE":
                self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_BOOTSTRAP_NOT_READY")
                return
            if (getattr(attempt, "close_worker_alive", True) is not False
                    or getattr(attempt, "pending_paper_orders", None) != 0
                    or getattr(attempt, "active_bootstrap_calls", None) != 0
                    or getattr(attempt, "active_application_write_scopes", None) != 0
                    or not self._resource_cursor_complete(attempt)):
                self._set(state="BUSY", phase="BOOTSTRAP_DRAIN", reason="PAPER_BOOTSTRAP_NOT_READY")
                return
            if not self._join_profile_handlers(deadline):
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_PROFILE_HANDLERS_ACTIVE")
                return
            with self._guard:
                host_preferences_service = self._host_preferences_service
            if host_preferences_service is not None:
                self._sandbox_notification_stop.set()
                sandbox_worker = self._sandbox_notification_worker
                if sandbox_worker is not None and sandbox_worker.is_alive():
                    sandbox_worker.join(timeout=min(5.0, deadline.remaining()))
                    if sandbox_worker.is_alive():
                        self._set(state="BUSY", phase="LEASE_DRAIN", reason="HOST_SANDBOX_NOTIFICATION_WORKER_ACTIVE")
                        return
                remaining = deadline.remaining()
                if remaining <= 0:
                    self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_HOST_EXIT_TIMEOUT")
                    return
                with self._guard:
                    self._host_services_close_status = {"state": "CLOSING", "error": None, "source": None}
                try:
                    service_status = host_preferences_service.close(
                        timeout_seconds=min(5.0, remaining),
                    )
                except Exception:
                    service_status = None
                with self._guard:
                    self._host_services_close_status = self._project_host_services_close(service_status)
                if type(service_status) is not dict or service_status.get("state") != "CLOSED":
                    service_error = self._host_services_close_status["error"]
                    self._set(
                        state="BUSY",
                        phase="LEASE_DRAIN",
                        reason=service_error,
                    )
                    return
            # The private Weixin subprocesses write under this profile outside
            # the Python lease APIs. Drain them before transfer or lease release.
            handler = getattr(self._server, "RequestHandlerClass", None)
            weixin = getattr(handler, "_aqn_personal_weixin", None)
            if weixin is not None and not weixin.close(timeout=deadline.remaining()):
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_HOST_WEIXIN_DRAIN_BUSY")
                return
            with self._guard:
                if self._transfer_hold:
                    self._state = "BUSY"
                    self._phase = "LEASE_DRAIN"
                    self._reason = "PROFILE_TRANSFER_READY_FOR_CAPTURE"
                    self._changed.notify_all()
                    return
                self._lease_fence = True
                self._phase = "LEASE_DRAIN"
                self._state = "PREPARING"
            if not self._join_profile_handlers(deadline):
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_PROFILE_HANDLERS_ACTIVE")
                return
            # Re-observe original Bootstrap after the route fence. Its status
            # is a memory-only projection and includes actual close-driver exit.
            attempt = self._bootstrap_attempt(close_id)
            if attempt is None or getattr(attempt, "state", None) != "READY_FOR_LEASE_RELEASE":
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_BOOTSTRAP_NOT_READY")
                return
            if (getattr(attempt, "close_worker_alive", True) is not False
                    or getattr(attempt, "pending_paper_orders", None) != 0
                    or getattr(attempt, "active_bootstrap_calls", None) != 0
                    or getattr(attempt, "active_application_write_scopes", None) != 0
                    or not self._resource_cursor_complete(attempt)):
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_BOOTSTRAP_NOT_READY")
                return
            if deadline.remaining() <= 0:
                self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_HOST_EXIT_TIMEOUT")
                return
            self._set(state="LEASE_DRAIN", phase="LEASE_DRAIN", reason=None)
            lease_attempt = self._lease.begin_close_bounded(
                close_id=close_id, timeout_seconds=deadline.remaining()
            )
            ticket = getattr(lease_attempt, "ticket", None)
            if ticket is not None:
                with self._guard:
                    self._lease_ticket = ticket
            with self._guard:
                if getattr(lease_attempt, "close_id", None) != close_id:
                    self._lease_state = "RELEASE_UNCERTAIN"
                    self._state = "BUSY"
                    self._phase = "LEASE_DRAIN"
                    self._reason = "PAPER_LEASE_CLOSE_UNCERTAIN"
                    return
                if getattr(lease_attempt, "state", None) == "RELEASED":
                    self._lease_state = "RELEASED"
                elif getattr(lease_attempt, "state", None) == "READY_TO_RELEASE":
                    self._lease_state = "READY_TO_RELEASE"
                elif getattr(lease_attempt, "state", None) in {"BUSY", "BUSY_SELF", "BUSY_SNAPSHOT"}:
                    self._lease_state = "BUSY"
                    self._state = "BUSY"
                    self._phase = "LEASE_DRAIN"
                    self._reason = getattr(lease_attempt, "reason_code", None) or "PROFILE_LEASE_CLOSE_BUSY"
                    return
                elif getattr(lease_attempt, "state", None) == "RELEASE_UNCERTAIN":
                    self._lease_state = "RELEASE_UNCERTAIN"
                    self._state = "BUSY"
                    self._phase = "LEASE_RELEASE"
                    self._reason = "PROFILE_LEASE_RELEASE_UNCERTAIN"
                    return
                else:
                    self._lease_state = None
                    self._state = "BUSY"
                    self._phase = "LEASE_DRAIN"
                    self._reason = "PAPER_LEASE_CLOSE_UNVERIFIED"
                    return
            with self._guard:
                ticket = self._lease_ticket
            if ticket is None:
                self._set(state="BUSY", phase="LEASE_RELEASE", reason="PAPER_LEASE_TICKET_UNAVAILABLE", lease_state="RELEASE_UNCERTAIN")
                return
            status = self._lease.close_attempt_status(ticket)
            if getattr(status, "close_id", None) != close_id:
                self._set(state="BUSY", phase="LEASE_RELEASE", reason="PAPER_LEASE_CLOSE_UNCERTAIN", lease_state="RELEASE_UNCERTAIN")
                return
            if getattr(status, "state", None) != "RELEASED":
                if getattr(status, "state", None) == "READY_TO_RELEASE" and deadline.remaining() > 0:
                    status = self._lease.finish_close(ticket)
                if getattr(status, "state", None) != "RELEASED":
                    lease_state = "RELEASE_UNCERTAIN" if getattr(status, "state", None) == "RELEASE_UNCERTAIN" else "BUSY"
                    self._set(state="BUSY", phase="LEASE_RELEASE", reason="PROFILE_LEASE_RELEASE_UNCERTAIN" if lease_state == "RELEASE_UNCERTAIN" else "PROFILE_LEASE_CLOSE_BUSY", lease_state=lease_state)
                    return
            with self._guard:
                self._lease_state = "RELEASED"
            if deadline.remaining() <= 0:
                self._set(state="BUSY", phase="BOOTSTRAP_FINISH", reason="PAPER_HOST_EXIT_TIMEOUT", lease_state="RELEASED")
                return
            self._set(state="PREPARING", phase="BOOTSTRAP_FINISH", reason=None, lease_state="RELEASED")
            finished = self._bootstrap.finish_close_bounded(close_id=close_id, lease_ticket=ticket)
            if getattr(finished, "state", None) != "CLOSED" or getattr(finished, "close_id", None) != close_id:
                self._set(state="BUSY", phase="BOOTSTRAP_FINISH", reason="PAPER_BOOTSTRAP_FINISH_UNVERIFIED", lease_state="RELEASED")
                return
            with self._guard:
                self._bootstrap_status = finished
                self._host_worker_candidate_ready = True
                self._phase = "HTTP_REPLY_PENDING"
                self._state = "BUSY"
                self._reason = None
                self._route_state = "FENCED"
                self._lease_state = "RELEASED"
        except HostExitError as exc:
            self._set(state="BUSY", phase="LEASE_DRAIN", reason=exc.code)
        except Exception:
            self._set(state="BUSY", phase="LEASE_DRAIN", reason="PAPER_HOST_EXIT_DEPENDENCY_UNAVAILABLE")
        finally:
            with self._guard:
                self._host_call_inflight = False
                if self._host_worker is threading.current_thread():
                    self._host_worker_ended_ready = self._host_worker_candidate_ready
                self._changed.notify_all()

    @staticmethod
    def _project_host_services_close(value):
        from aq_next.paper_background_host import _NOTIFICATION_SOURCE_NAMES

        if type(value) is not dict:
            return {"state": "BUSY", "error": "PAPER_HOST_SERVICES_CLOSE_UNCONFIRMED", "source": None}
        state = "CLOSED" if value.get("state") == "CLOSED" else "BUSY"
        error = value.get("error")
        if state == "CLOSED":
            error = None
        elif type(error) is not str or error not in _HOST_SERVICE_CLOSE_ERRORS:
            error = "PAPER_HOST_SERVICES_CLOSE_UNCONFIRMED"
        source = value.get("source")
        if error != "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE" or source not in _NOTIFICATION_SOURCE_NAMES:
            source = None
        return {"state": state, "error": error, "source": source}

    @staticmethod
    def _resource_cursor_complete(attempt: object) -> bool:
        index = getattr(attempt, "resource_action_index", None)
        count = getattr(attempt, "resource_action_count", None)
        if index is None and count is None:
            return getattr(attempt, "resources_state", None) == "ABSENT"
        return (
            type(index) is int and type(count) is int
            and index >= 0 and count >= 0 and index == count
        )

    def _refresh(self, expected_close_id: str | None = None) -> None:
        with self._guard:
            close_id = self._close_id
            worker = self._host_worker
            http_worker = self._http_worker
            http_candidate = self._http_closed_candidate
            candidate = self._host_worker_candidate_ready
            route_state = self._route_state
            generation_seen = self._generation_seen
            in_flight = self._host_call_inflight
        if close_id is not None and (expected_close_id is None or expected_close_id == close_id):
            attempt = self._bootstrap_attempt(close_id)
        else:
            attempt = None
        host_alive = worker.is_alive() if worker is not None else False
        with self._guard:
            http_workers = tuple(self._http_workers)
        http_alive = any(self._thread_pending_or_alive(item) for item in http_workers)
        profile_count, _http_count = self._counts()
        with self._guard:
            if (self._state == "BLOCKED_PRECONDITION" and route_state == "FENCED"
                    and not in_flight and not host_alive and not generation_seen
                    and (attempt is None or getattr(attempt, "generation", None) is None)
                    and profile_count == 0):
                self._route_state = "OPEN"
            if (candidate and not host_alive and self._lease_state == "RELEASED"
                    and self._state not in {"HTTP_DRAINING", "CLOSED"}
                    and attempt is not None and getattr(attempt, "state", None) == "CLOSED"
                    and getattr(attempt, "close_worker_alive", True) is False):
                self._host_worker_ended_ready = True
                self._state = "READY_FOR_HOST_EXIT"
                self._phase = "HTTP_REPLY_PENDING"
                self._reason = None
                if self._route_state == "FENCED":
                    self._route_state = "FENCED"
            actual_threads = self._actual_request_threads()
            if (http_candidate and self._http_server_close_done and not http_alive and self._serve_thread is not None
                    and not self._serve_thread.is_alive() and actual_threads == ()):
                self._state = "CLOSED"
                self._phase = "CLOSED"
                self._route_state = "DRAINED"
                self._reason = None
                self._closed_observed = True
            self._changed.notify_all()

    def host_exit_status(self, *, close_id: object | None = None) -> dict[str, Any]:
        if close_id is not None:
            close_id = _canonical_close_id(close_id)
        self._refresh(close_id)
        return self._status_dict(expected_close_id=close_id)

    def _status_dict(self, expected_close_id: str | None = None) -> dict[str, Any]:
        with self._guard:
            close_id = self._close_id
            if expected_close_id is not None and close_id != expected_close_id:
                raise HostExitError("PAPER_HOST_EXIT_CLOSE_ID_NOT_FOUND")
            state = self._state
            phase = self._phase
            reason = self._reason
            route_state = self._route_state
            lease_state = self._lease_state
            deadline = self._http_deadline if state == "HTTP_DRAINING" else self._deadline
            host_worker = self._host_worker
            http_worker = self._http_worker
            ticket = self._lease_ticket
            host_services = dict(self._host_services_close_status) if self._host_services_close_status else None
        if close_id is not None:
            attempt = self._bootstrap_attempt(close_id)
            bootstrap = attempt.as_dict() if attempt is not None else None
        else:
            bootstrap = None
        if ticket is not None:
            try:
                lease_attempt = self._lease.close_attempt_status(ticket)
                lease_state_value = getattr(lease_attempt, "state", None)
                if lease_state_value in _LEASE_STATES:
                    lease_state = lease_state_value
            except Exception:
                pass
        active_profile, active_http = self._counts()
        serve_alive = self._serve_thread.is_alive() if self._serve_thread is not None else False
        host_alive = host_worker.is_alive() if host_worker is not None else False
        with self._guard:
            http_workers = tuple(self._http_workers)
        http_alive = any(self._thread_pending_or_alive(item) for item in http_workers)
        if state not in _HOST_STATES:
            state = "BUSY"
        if phase not in _HOST_PHASES:
            phase = "PRECONDITION"
        if lease_state not in _LEASE_STATES:
            lease_state = None
        if route_state not in _ROUTE_STATES:
            route_state = "FENCED"
        can_cancel = bool(
            state == "BLOCKED_PRECONDITION" and route_state in {"FENCED", "OPEN"}
            and not host_alive and not self._generation_seen
        )
        can_retry = bool(close_id is not None and state not in {"CLOSED", "READY_FOR_HOST_EXIT"} and not host_alive)
        return {
            "schema": "AQN-PAPER-HOST-EXIT/1",
            "close_id": close_id,
            "state": state,
            "phase": phase,
            "reason_code": reason,
            "host_services": host_services,
            "bootstrap": bootstrap,
            "lease_state": lease_state,
            "route_state": route_state,
            "active_profile_handlers": active_profile,
            "active_http_handlers": active_http,
            "host_worker_alive": host_alive,
            "http_worker_alive": http_alive,
            "remaining_seconds": deadline.remaining() if deadline is not None else None,
            "can_cancel": can_cancel,
            "can_retry": can_retry,
        }


__all__ = ["HostExitError", "HostExitOwner", "is_issued_host_exit_owner"]
