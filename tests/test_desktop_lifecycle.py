from __future__ import annotations

from http.server import BaseHTTPRequestHandler
import os
from pathlib import Path
import subprocess
import socket
import sys
from urllib.error import URLError
from urllib.request import urlopen
from threading import Event as ThreadEvent, Thread, get_ident

import pytest

from aq_next import desktop


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200 if self.path == "/health" else 404)
        self.end_headers()

    def log_message(self, *_args):
        pass


class Event:
    def __init__(self):
        self.callback = None

    def __iadd__(self, callback):
        self.callback = callback
        return self


class FakeWindow:
    def __init__(self):
        self.events = type("Events", (), {"closed": Event()})()


class FakeWebview:
    def __init__(self):
        self.window = FakeWindow()
        self.created = None
        self.settings = {"ALLOW_DOWNLOADS": False}

    def create_window(self, title, url, **kwargs):
        assert self.settings["ALLOW_DOWNLOADS"] is True
        self.created = (title, url, kwargs)
        return self.window

    def start(self):
        self.window.events.closed.callback()


def test_start_backend_requires_an_explicit_profile_bound_handler():
    with pytest.raises(RuntimeError, match="PROFILE_BOUND_HANDLER_REQUIRED"):
        desktop.start_backend()


def test_safe_host_exit_request_runs_off_ui_callback_thread_and_deduplicates(monkeypatch):
    request_started = ThreadEvent()
    release_request = ThreadEvent()
    request_finished = ThreadEvent()
    failure_notified = ThreadEvent()
    window_shown = ThreadEvent()
    request_threads = []
    request_calls = []
    caller_thread = get_ident()

    class Window:
        def show(self):
            window_shown.set()

    def request():
        request_calls.append(True)
        request_threads.append(get_ident())
        request_started.set()
        release_request.wait(timeout=2)
        request_finished.set()
        return {"state": "BLOCKED_PRECONDITION", "reason_code": "PAPER_PAUSED_REQUIRED"}

    monkeypatch.setattr(desktop, "_native_confirm_host_exit", lambda: True)
    monkeypatch.setattr(desktop, "_host_exit_notice", lambda _result: failure_notified.set())
    callback = desktop._safe_host_exit_callback({"window": Window()}, request)
    try:
        callback()
        assert request_started.wait(timeout=2)
        callback()
        assert request_calls == [True]
        assert request_threads[0] != caller_thread
        assert not request_finished.is_set()
    finally:
        release_request.set()
    assert request_finished.wait(timeout=2)
    assert failure_notified.wait(timeout=2)
    assert window_shown.is_set()


def test_background_close_uses_current_tray_registration():
    calls = []
    permit_close = ThreadEvent()

    class Window:
        def hide(self):
            calls.append("hide")

    window = Window()
    close = desktop._background_window_close_callback(
        window, lambda: calls.append("safe-exit"), permit_close,
    )
    # Registration is not known when the callback is installed.
    assert close() is False
    window.tray_available = True
    assert close() is False
    # Explorer can later lose the registered reopen path.
    window.tray_available = False
    assert close() is False
    permit_close.set()
    assert close() is True
    assert calls == ["safe-exit", "hide", "safe-exit"]


@pytest.mark.skipif(os.name != "nt", reason="Windows process-handle semantics")
@pytest.mark.parametrize(
    "handle,last_error,wait_result,exited",
    [(0, 5, 0, False), (0, 87, 0, True), (1, 0, 0, True),
     (1, 0, 0x102, False), (1, 0, 0xFFFFFFFF, False)],
)
def test_background_exit_requires_positive_windows_process_evidence(
    monkeypatch, handle, last_error, wait_result, exited,
):
    import ctypes
    from types import SimpleNamespace

    closed_handles = []
    api = SimpleNamespace(
        OpenProcess=lambda *_args: handle,
        WaitForSingleObject=lambda *_args: wait_result,
        CloseHandle=lambda value: closed_handles.append(value),
    )
    monkeypatch.setattr(ctypes, "WinDLL", lambda *_args, **_kwargs: api)
    monkeypatch.setattr(ctypes, "get_last_error", lambda: last_error)
    assert desktop._background_process_has_exited(1234) is exited
    assert closed_handles == ([handle] if handle else [])


@pytest.mark.parametrize("confirmed", [False, True])
def test_close_without_tray_preserves_foreground_when_exit_cancelled_or_blocked(
    monkeypatch, confirmed,
):
    calls = []
    notified = ThreadEvent()

    class Window:
        tray_available = False

        def hide(self):
            pytest.fail("an unavailable tray cannot reopen a hidden window")

        def show(self):
            calls.append("show")

    def request():
        calls.append("request")
        return {"state": "BLOCKED_PRECONDITION", "reason_code": "PAPER_PAUSED_REQUIRED"}

    monkeypatch.setattr(desktop, "_native_confirm_host_exit", lambda: confirmed)
    monkeypatch.setattr(desktop, "_host_exit_notice", lambda _result: notified.set())
    window = Window()
    close = desktop._background_window_close_callback(
        window,
        desktop._safe_host_exit_callback({"window": window}, request),
        ThreadEvent(),
    )
    assert close() is False
    if confirmed:
        assert notified.wait(timeout=2)
        assert calls == ["request", "show"]
    else:
        assert calls == []


def test_attached_window_without_tray_waits_for_original_host_close(monkeypatch, tmp_path):
    from types import SimpleNamespace

    backend_closed = ThreadEvent()
    connection_notice = ThreadEvent()
    request_started = ThreadEvent()
    window_closed = ThreadEvent()
    confirmations = []
    requests = []
    record = SimpleNamespace(instance_id="original-owner", process_id=1234)
    base_url = "http://127.0.0.1:23456/"

    class Window:
        tray_available = False

        def __init__(self):
            self.events = SimpleNamespace(closing=Event())

        def hide(self):
            pytest.fail("attached foreground must remain accessible without a tray")

        def show(self):
            pass

        def destroy(self):
            assert self.events.closing.callback() is True
            window_closed.set()

    class Host:
        settings = {}

        def __init__(self):
            self.window = Window()
            self.opened_url = None

        def create_window(self, *args, **kwargs):
            self.opened_url = kwargs.get("url", args[1] if len(args) > 1 else None)
            return self.window

        def start(self):
            assert connection_notice.wait(timeout=3)
            assert not window_closed.is_set()
            assert self.window.events.closing.callback() is False
            assert request_started.wait(timeout=2)
            assert not window_closed.is_set()
            backend_closed.set()
            assert window_closed.wait(timeout=3)

    def request(url, token):
        requests.append((url, token))
        request_started.set()
        return {"state": "HTTP_DRAINING"}

    def confirm():
        confirmations.append(True)
        return True

    monkeypatch.setattr(desktop, "_background_menu", lambda *_args: [])
    monkeypatch.setattr(desktop, "_native_confirm_host_exit", confirm)
    monkeypatch.setattr(desktop, "_window_csrf_token", lambda *_args, **_kwargs: "test-token")
    monkeypatch.setattr(desktop, "_request_background_host_exit", request)
    monkeypatch.setattr(
        desktop, "_background_process_has_exited", lambda _pid: backend_closed.is_set(),
    )
    monkeypatch.setattr(desktop, "_host_exit_notice", lambda _result: connection_notice.set())
    registry = SimpleNamespace(
        lookup=lambda **_kwargs: None,
    )
    host = Host()
    desktop._attach_foreground_window(
        webview_module=host, profile_root=tmp_path / "profile",
        base_url=base_url, registry=registry, record=record, opener=urlopen,
    )
    assert host.opened_url == base_url + "?mode=paper"
    assert requests == [(base_url, "test-token")]
    assert confirmations == [True]


def test_attached_native_window_closes_when_owner_exits_before_hwnd(monkeypatch, tmp_path):
    from types import SimpleNamespace

    startup_checked = ThreadEvent()
    window_closed = ThreadEvent()

    class Window:
        def __init__(self):
            self.events = SimpleNamespace(closing=Event())
            self.handle = None

        @property
        def hwnd(self):
            handle = self.handle
            startup_checked.set()
            return handle

        def destroy(self):
            if self.hwnd is not None:
                assert self.events.closing.callback() is True
                window_closed.set()

    window = Window()

    def start():
        assert startup_checked.wait(timeout=3)
        window.handle = 1
        assert window_closed.wait(timeout=2)

    host = SimpleNamespace(
        __aq_next_backend__="win32-webview2",
        create_window=lambda *_args, **_kwargs: window,
        start=start,
    )
    monkeypatch.setattr(desktop, "_background_menu", lambda *_args: [])
    monkeypatch.setattr(desktop, "_background_process_has_exited", lambda _pid: True)
    desktop._attach_foreground_window(
        webview_module=host, profile_root=tmp_path / "profile",
        base_url="http://127.0.0.1:23456/",
        registry=SimpleNamespace(lookup=lambda **_kwargs: None),
        record=SimpleNamespace(instance_id="original-owner", process_id=1234),
        opener=urlopen,
    )


def test_paper_entry_url_is_same_origin_and_rejects_other_targets():
    base = "http://127.0.0.1:23456/"
    assert desktop._paper_workbench_url(base) == base + "?mode=paper"
    assert desktop._paper_workbench_url(base + "?mode=paper") == base + "?mode=paper"
    for value in (
        "https://127.0.0.1:23456/",
        "http://example.invalid:23456/",
        "http://127.0.0.1:23456/other",
        "http://127.0.0.1:23456/?mode=offline",
    ):
        with pytest.raises(ValueError, match="^PAPER_WORKBENCH_URL_INVALID$"):
            desktop._paper_workbench_url(value)


def test_desktop_uses_random_loopback_port_and_closes_backend():
    host = FakeWebview()
    desktop.run_desktop(webview_module=host, handler=HealthHandler)
    title, url, options = host.created
    assert title == desktop.WINDOW_TITLE
    assert url.startswith("http://127.0.0.1:") and not url.startswith("http://127.0.0.1:8765")
    assert options["min_size"] == (960, 640)
    # The point is that the backend stopped accepting connections.  Windows does
    # not guarantee a prompt RST once a listener is closed: the stack can drop
    # the SYN instead, so the connect blocks to its timeout and urllib surfaces a
    # bare TimeoutError rather than URLError (they are sibling OSError
    # subclasses).  Which one arrives depends on how settled the port is, which
    # made this assertion order-dependent and flaky.  Both outcomes mean the
    # handshake never completed; a backend still accepting would let urlopen
    # succeed and fail the test either way.
    with pytest.raises((URLError, TimeoutError)):
        urlopen(url + "health", timeout=0.2)


def test_readiness_failure_closes_backend_without_creating_window():
    host = FakeWebview()

    def offline(*_args, **_kwargs):
        raise OSError("offline")

    try:
        desktop.run_desktop(webview_module=host, handler=HealthHandler, opener=offline, sleeper=lambda _delay: None)
    except RuntimeError as exc:
        assert "did not become ready" in str(exc)
    else:
        raise AssertionError("expected readiness failure")
    assert host.created is None


def test_window_creation_failure_closes_backend():
    class FailingWebview(FakeWebview):
        def create_window(self, *_args, **_kwargs):
            raise RuntimeError("GUI unavailable")

    with pytest.raises(RuntimeError, match="GUI unavailable"):
        desktop.run_desktop(webview_module=FailingWebview(), handler=HealthHandler)


def test_desktop_startup_failure_releases_explicit_profile_lease(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease

    class FailingWebview(FakeWebview):
        def create_window(self, *_args, **_kwargs):
            raise RuntimeError("GUI unavailable")

    profile = tmp_path / "profile"
    with pytest.raises(RuntimeError, match="GUI unavailable"):
        desktop.run_desktop(
            webview_module=FailingWebview(), handler=HealthHandler, profile_root=profile,
        )
    with ProfileLease.acquire(profile):
        pass


def test_default_desktop_acquires_frozen_profile_before_binding_resources(tmp_path, monkeypatch):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    data_root = tmp_path / "data-root"
    profile = data_root / "profile"
    bound = []

    def bootstrap(lease):
        assert lease.profile_root == profile
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(profile)
        bound.append(profile)
        raise RuntimeError("bootstrap observed")

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    monkeypatch.setattr(desktop, "_default_application_factory", bootstrap)
    with pytest.raises(RuntimeError, match="bootstrap observed"):
        desktop.run_desktop(webview_module=FakeWebview())
    assert bound == [profile]
    with ProfileLease.acquire(profile):
        pass


def test_default_desktop_bootstraps_read_only_not_ready_application(tmp_path):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "profile"
    desktop.run_desktop(webview_module=FakeWebview(), profile_root=profile)

    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
        assert application.status()["status"] == "NOT_READY"
        assert application.status()["broker_capability"] is False
        application.close()
    finally:
        lease.close()
    assert not any(
        (profile / name).exists()
        for name in (
            "model-budget.sqlite3", "paper.sqlite3", "jobs.sqlite3",
            "paper-session.sqlite3", "paper-scheduler.sqlite3", "paper-scheduler.anchor",
        )
    )


def test_internal_calendar_worker_route_precedes_argparse_and_profile_setup(monkeypatch):
    from aq_next.data import trading_calendar

    seen = []
    monkeypatch.setattr(
        trading_calendar, "worker_main",
        lambda arguments: seen.append(list(arguments)) or 0,
    )
    with pytest.raises(SystemExit) as exit_code:
        desktop.main([
            "--aqn-internal-trading-calendar-worker", "request.json", "result.json",
        ])
    assert exit_code.value.code == 0
    assert seen == [["request.json", "result.json"]]


def test_transferred_lease_closes_resources_after_drain_before_release(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    observed = []

    def close_resource():
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(profile)
        observed.append("closed-after-drain")

    desktop.run_desktop(
        webview_module=FakeWebview(),
        handler=HealthHandler,
        profile_root=profile,
        profile_lease=lease,
        close_after_drain=close_resource,
    )
    assert observed == ["closed-after-drain"]
    with ProfileLease.acquire(profile):
        pass


def test_application_factory_closes_application_after_drain_before_lease_release(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
    from test_paper_application import _create, model_url

    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, profile, lease, _snapshots, _client, _clock = _create(tmp_path, url)
    observed = []

    def factory(transferred):
        assert transferred is lease
        original_close = application.close
        def close():
            with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
                ProfileLease.acquire(profile)
            observed.append("application-closed")
            original_close()
        application.close = close
        return application

    try:
        desktop.run_desktop(
            webview_module=FakeWebview(), profile_root=profile, profile_lease=lease,
            application_factory=factory,
        )
        assert observed == ["application-closed"]
        with ProfileLease.acquire(profile):
            pass
    finally:
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_application_close_failure_keeps_outer_lease(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
    from test_paper_application import _create, model_url

    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, profile, lease, _snapshots, _client, _clock = _create(tmp_path, url)

    def factory(_lease):
        application.close = lambda: (_ for _ in ()).throw(RuntimeError("application busy"))
        return application

    try:
        with pytest.raises(RuntimeError, match="application busy"):
            desktop.run_desktop(
                webview_module=FakeWebview(), profile_root=profile,
                profile_lease=lease, application_factory=factory,
            )
        lease.assert_owner()
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(profile)
    finally:
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_application_factory_rejects_explicit_handler_before_factory_runs(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease

    lease = ProfileLease.acquire(tmp_path / "profile")
    called = []
    try:
        with pytest.raises(RuntimeError, match="APPLICATION_FACTORY_HANDLER_CONFLICT"):
            desktop.run_desktop(
                webview_module=FakeWebview(), handler=HealthHandler, profile_root=lease.profile_root,
                profile_lease=lease, application_factory=lambda _lease: called.append(True),
            )
        assert called == []
        lease.assert_owner()
    finally:
        lease.close()


def test_backend_close_failure_is_retryable():
    class Server:
        def __init__(self):
            self.shutdown_calls = 0

        def shutdown(self):
            self.shutdown_calls += 1
            if self.shutdown_calls == 1:
                raise RuntimeError("transient drain failure")

        def server_close(self):
            pass

    class Thread:
        def join(self, timeout=None):
            pass

    server = Server()
    backend = desktop.Backend(server, Thread(), "http://127.0.0.1:1/")
    with pytest.raises(RuntimeError, match="transient drain failure"):
        backend.close()
    backend.close()
    assert backend._drained is True
    assert server.shutdown_calls == 2


def test_transferred_lease_root_must_match(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    first = tmp_path / "first"
    lease = ProfileLease.acquire(first)
    try:
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_MISMATCH"):
            desktop.run_desktop(
                webview_module=FakeWebview(),
                handler=HealthHandler,
                profile_root=tmp_path / "second",
                profile_lease=lease,
            )
        lease.assert_owner()
    finally:
        lease.close()


def test_validation_main_transfers_existing_lease_until_resource_close(tmp_path, monkeypatch):
    from aq_next import validation_session, web, workbench
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    profile = tmp_path / "validation-profile"
    lease = ProfileLease.acquire(profile)
    closed = []

    class Session:
        profile_dir = profile
        profile_lease = lease

        def close(self):
            with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
                ProfileLease.acquire(profile)
            closed.append("session")
            lease.close()

    session = Session()
    monkeypatch.setattr(validation_session, "create_validation_session", lambda _parent: session)
    monkeypatch.setattr(workbench, "Workbench", lambda root, validation_session: (root, validation_session))
    monkeypatch.setattr(web, "handler_for_workbench", lambda bench: ("handler", bench))

    def run_with_transfer(**kwargs):
        assert kwargs["profile_root"] == profile
        assert kwargs["profile_lease"] is lease
        assert kwargs["handler"] == ("handler", (profile, session))
        kwargs["close_after_drain"]()

    monkeypatch.setattr(desktop, "run_desktop", run_with_transfer)
    desktop.main(["--validation-session", str(tmp_path / "sessions")])
    assert closed == ["session"]
    with ProfileLease.acquire(profile):
        pass


def test_main_reports_profile_in_use_without_unhandled_exception(monkeypatch):
    from aq_next.persistence.profile_lease import ProfileLeaseError

    notices = []

    def reject_duplicate(*, profile_root=None, **_kwargs):
        raise ProfileLeaseError("PROFILE_IN_USE", "profile is owned by another process")

    monkeypatch.setattr(desktop, "run_desktop", reject_duplicate)
    monkeypatch.setattr(desktop, "_show_profile_in_use_notice", lambda: notices.append("shown"))
    with pytest.raises(SystemExit) as exit_state:
        desktop.main([])
    assert exit_state.value.code == 2
    assert notices == ["shown"]


def test_frozen_main_shows_actionable_startup_failure_without_raw_exception(monkeypatch):
    error = RuntimeError(
        "Windows desktop runtime could not load. Check the installed Microsoft Edge "
        "WebView2 Runtime and deployed WebView2Loader.dll. API_KEY=do-not-display"
    )
    notices = []
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(desktop, "run_desktop", lambda **_kwargs: (_ for _ in ()).throw(error))
    monkeypatch.setattr(desktop, "_show_desktop_startup_error", notices.append)

    with pytest.raises(SystemExit) as exit_state:
        desktop.main([])

    assert exit_state.value.code == 1
    assert notices == [error]
    message = desktop._desktop_startup_error_message(error)
    assert "WebView2 Runtime" in message
    assert "API_KEY" not in message
    assert "do-not-display" not in message


def test_backend_drain_failure_does_not_release_profile_lease(tmp_path, monkeypatch):
    from aq_next.persistence import profile_lease

    class Lease:
        closed = False

        def close(self):
            self.closed = True

    class Backend:
        url = "http://127.0.0.1:1/"
        _drained = False

        def close(self):
            raise RuntimeError("request drain failed")

    lease = Lease()
    monkeypatch.setattr(profile_lease.ProfileLease, "acquire", staticmethod(lambda _root: lease))
    monkeypatch.setattr(desktop, "start_backend", lambda **_kwargs: Backend())
    monkeypatch.setattr(desktop, "wait_until_ready", lambda *_args, **_kwargs: None)
    with pytest.raises(RuntimeError, match="request drain failed"):
        desktop.run_desktop(
            webview_module=FakeWebview(), handler=HealthHandler, profile_root=tmp_path / "profile",
        )
    assert lease.closed is False


def test_transferred_lease_and_resource_stay_open_when_drain_fails(tmp_path, monkeypatch):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    class Backend:
        url = "http://127.0.0.1:1/"
        _drained = False

        def close(self):
            raise RuntimeError("request drain failed")

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    closed = []
    monkeypatch.setattr(desktop, "start_backend", lambda **_kwargs: Backend())
    monkeypatch.setattr(desktop, "wait_until_ready", lambda *_args, **_kwargs: None)
    try:
        with pytest.raises(RuntimeError, match="request drain failed"):
            desktop.run_desktop(
                webview_module=FakeWebview(),
                handler=HealthHandler,
                profile_root=profile,
                profile_lease=lease,
                close_after_drain=lambda: closed.append(True),
            )
        assert closed == []
        lease.assert_owner()
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(profile)
    finally:
        lease.close()


_DESKTOP_IMPORT_PROBE = """import os, sys
sys.dont_write_bytecode = True
def audit(event, args):
    if event.startswith('socket.') or event in {'subprocess.Popen', 'os.system', 'os.posix_spawn'}:
        raise AssertionError('desktop import attempted external I/O')
    if event == 'open' and isinstance(args[0], (str, bytes, os.PathLike)):
        mode, flags = args[1] or '', args[2]
        if any(char in mode for char in 'wax+') or flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            raise AssertionError('desktop import attempted a filesystem write')
sys.addaudithook(audit)
import aq_next.desktop
"""


def test_importing_desktop_does_not_create_default_profile(tmp_path):
    data_dir = tmp_path / "isolated-data"
    environment = os.environ.copy()
    environment["AQ_NEXT_DATA_DIR"] = str(data_dir)
    source_dir = str(Path(__file__).parents[1] / "src")
    environment["PYTHONPATH"] = source_dir + os.pathsep + environment.get("PYTHONPATH", "")
    completed = subprocess.run(
        [sys.executable, "-c", _DESKTOP_IMPORT_PROBE],
        env=environment,
        check=True,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
    )
    assert completed.stderr == ""
    assert not data_dir.exists()


def test_close_drains_active_request_before_releasing_session():
    entered, release, request_finished, session_closed = (ThreadEvent() for _ in range(4))

    class BlockingHandler(HealthHandler):
        def do_GET(self):
            entered.set()
            assert release.wait(3)
            super().do_GET()
            request_finished.set()

    backend = desktop.start_backend(handler=BlockingHandler)
    def request():
        with urlopen(backend.url + "health", timeout=4) as response:
            assert response.status == 200
    client = Thread(target=request)
    client.start()
    assert entered.wait(2)

    def shutdown_then_release_session():
        backend.close()
        assert request_finished.is_set()
        session_closed.set()

    closer = Thread(target=shutdown_then_release_session)
    closer.start()
    try:
        assert not session_closed.wait(0.2)
    finally:
        release.set()
        client.join(5)
        closer.join(5)
    assert not client.is_alive() and not closer.is_alive()
    assert session_closed.is_set()
    backend.close()  # repeated close is harmless


def test_profile_lease_remains_held_until_desktop_request_drain_finishes(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

    entered, release, closing = (ThreadEvent() for _ in range(3))

    class BlockingHandler(HealthHandler):
        def do_GET(self):
            if self.path == "/block":
                entered.set()
                assert release.wait(3)
                self.send_response(200)
                self.end_headers()
                return
            super().do_GET()

    class ClosingWebview(FakeWebview):
        def start(self):
            def request():
                with urlopen(self.created[1] + "block", timeout=4) as response:
                    assert response.status == 200

            client = Thread(target=request)
            client.start()
            assert entered.wait(2)
            closing.set()
            self.window.events.closed.callback()
            client.join(5)
            assert not client.is_alive()

    profile = tmp_path / "profile"
    failures = []

    def run():
        try:
            desktop.run_desktop(
                webview_module=ClosingWebview(), handler=BlockingHandler, profile_root=profile,
            )
        except BaseException as exc:
            failures.append(exc)

    runner = Thread(target=run)
    runner.start()
    assert closing.wait(3)
    with pytest.raises(ProfileLeaseError) as conflict:
        ProfileLease.acquire(profile)
    assert conflict.value.code == "PROFILE_IN_USE"
    release.set()
    runner.join(6)
    assert not runner.is_alive() and failures == []
    with ProfileLease.acquire(profile):
        pass


def test_close_interrupts_incomplete_headers_instead_of_waiting_forever(tmp_path):
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "untouched"
    lease = ProfileLease.acquire(profile)
    entered = ThreadEvent()

    class PartialHandler(handler_for_workbench(Workbench(profile, profile_lease=lease))):
        def setup(self):
            super().setup()
            entered.set()

    try:
        backend = desktop.start_backend(handler=PartialHandler)
        client = socket.create_connection(backend.server.server_address, timeout=2)
        client.sendall(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Partial:")
        assert entered.wait(2)
        finished = ThreadEvent()
        closer = Thread(target=lambda: (backend.close(), finished.set()))
        closer.start()
        try:
            assert finished.wait(6), "production request timeout must bound header draining"
        finally:
            client.close()
            closer.join(3)
        assert not closer.is_alive()
    finally:
        lease.close()
    assert profile.exists()
    assert {item.name for item in profile.iterdir()} == {".aq-next-profile.lock"}
