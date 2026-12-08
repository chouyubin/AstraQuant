from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from aq_next import desktop
from aq_next import personal_local_services as local_services


def _build_root(tmp_path: Path) -> Path:
    root = tmp_path / "build"
    model = root / "local-model-candidate-qwen3.6-35b-a3b"
    (model / "runtime" / "llama-b12244-win-cuda-12.4-x64").mkdir(parents=True)
    (model / "weights").mkdir()
    (model / "runtime" / "llama-b12244-win-cuda-12.4-x64" / "llama-server.exe").write_bytes(b"test")
    (model / "weights" / "Qwen3.6-35B-A3B-Q4_K_M.gguf").write_bytes(b"test")
    service = root / "data-services" / "aktools"
    (service / ".venv" / "Scripts").mkdir(parents=True)
    (service / ".venv" / "Lib" / "site-packages" / "aktools").mkdir(parents=True)
    (service / ".venv" / "Scripts" / "python.exe").write_bytes(b"test")
    (service / ".venv" / "Lib" / "site-packages" / "aktools" / "_version.py").write_text(
        '__version__ = "0.1.5"\n', encoding="utf-8",
    )
    return root


def test_existing_services_are_verified_and_never_owned_or_stopped(tmp_path, monkeypatch):
    root = _build_root(tmp_path)
    monkeypatch.setattr(local_services, "_probe_qwen", lambda **_kwargs: True)
    monkeypatch.setattr(local_services, "_probe_aktools", lambda _version: True)
    monkeypatch.setattr(
        local_services, "_launch_owned_process",
        lambda **_kwargs: pytest.fail("healthy services must not be relaunched"),
    )

    owner = local_services.PersonalLocalServices(root)
    owner.ensure(start_missing=True)

    assert owner.owned_process_names == ()
    owner.close()
    assert owner.owned_process_names == ()


def test_wrong_listener_identity_is_refused_without_starting_or_stopping(tmp_path, monkeypatch):
    root = _build_root(tmp_path)
    starts = []

    def mismatch():
        raise local_services.PersonalLocalServicesError(
            "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH",
        )

    monkeypatch.setattr(local_services, "_probe_qwen", mismatch)
    monkeypatch.setattr(local_services, "_probe_aktools", lambda _version: True)
    monkeypatch.setattr(local_services, "_launch_owned_process", lambda **kwargs: starts.append(kwargs))

    with pytest.raises(local_services.PersonalLocalServicesError) as error:
        local_services.PersonalLocalServices(root).ensure(start_missing=True)

    assert error.value.code == "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH"
    assert starts == []


def test_attached_host_checks_but_never_starts_missing_services(tmp_path, monkeypatch):
    import aq_next.paper_background_host as background_host

    root = _build_root(tmp_path)
    profile = tmp_path / "existing-profile"
    profile.mkdir()
    events = []

    class Registry:
        def __init__(self, _root):
            pass

        def lookup(self, *, opener):
            return SimpleNamespace(url="http://127.0.0.1:12345/", instance_id="existing")

    monkeypatch.setattr(background_host, "BackgroundHostRegistry", Registry)
    monkeypatch.setattr(desktop, "_load_webview", lambda: object())
    monkeypatch.setattr(
        desktop, "_attach_foreground_window",
        lambda **_kwargs: events.append("attached"),
    )
    monkeypatch.setattr(
        local_services, "verify_personal_local_services",
        lambda supplied: events.append(("verified", supplied)),
    )
    monkeypatch.setattr(
        local_services, "PersonalLocalServices",
        lambda *_args, **_kwargs: pytest.fail("attach path must not create an owning context"),
    )

    desktop._run_background_desktop(
        profile_root=profile,
        opener=lambda *_args, **_kwargs: None,
        sleeper=lambda _seconds: None,
        personal_local_services_root=root,
    )

    assert events == [("verified", root), "attached"]


def test_failure_after_first_start_closes_only_processes_started_here(tmp_path, monkeypatch):
    root = _build_root(tmp_path)
    qwen_calls = 0
    aktools_calls = 0
    closed = []

    class ActiveProcess:
        def poll(self):
            return None

    class OwnedTree:
        def __init__(self, name):
            self.name = name
            self.process = ActiveProcess()

        def close(self):
            closed.append(self.name)

    def probe_qwen(*, allow_model_loading=False):
        nonlocal qwen_calls
        qwen_calls += 1
        return True if allow_model_loading else None

    def probe_aktools(_version):
        nonlocal aktools_calls
        aktools_calls += 1
        if aktools_calls == 1:
            return None
        raise local_services.PersonalLocalServicesError(
            "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH",
        )

    monkeypatch.setattr(local_services, "_probe_qwen", probe_qwen)
    monkeypatch.setattr(local_services, "_probe_aktools", probe_aktools)
    monkeypatch.setattr(
        local_services.PersonalLocalServices, "_start_service",
        lambda self, name: OwnedTree(name),
    )

    owner = local_services.PersonalLocalServices(root)
    with pytest.raises(local_services.PersonalLocalServicesError) as error:
        owner.ensure(start_missing=True)

    assert error.value.code == "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH"
    assert closed == ["aktools", "qwen"]


def test_qwen_model_loading_503_is_only_tolerated_for_owned_startup(monkeypatch):
    loading = b'{"error":{"code":503,"type":"unavailable_error","message":"Loading model"}}'
    ready = b'{"status":"ok"}'
    models = b'{"data":[{"id":"qwen3.6-35b-a3b-local"}]}'
    responses = [
        (503, {"content-type": "application/json"}, loading),
        (200, {"content-type": "application/json"}, ready),
        (200, {"content-type": "application/json"}, models),
    ]
    calls = []

    def request(port, method, path, **_kwargs):
        calls.append((port, method, path))
        return responses.pop(0)

    class StartedProcess:
        def poll(self):
            return None

    owner = object.__new__(local_services.PersonalLocalServices)
    owner._owned = [SimpleNamespace(name="qwen", process=StartedProcess())]
    monkeypatch.setattr(local_services, "_http_request", request)
    monkeypatch.setattr(local_services.time, "sleep", lambda _seconds: None)

    owner._wait_for_ready("qwen", "0.1.5")

    assert calls == [
        (18998, "GET", "/health"),
        (18998, "GET", "/health"),
        (18998, "GET", "/v1/models"),
    ]


@pytest.mark.parametrize(
    "body",
    [
        b'{"error":{"code":503,"type":"unavailable_error","message":"backend busy"}}',
        b'{"error":{"code":503,"type":"other_error","message":"Loading model"}}',
        b'{"error":{"code":503,"type":"unavailable_error","message":"Loading model","extra":1}}',
    ],
)
def test_existing_or_unrecognized_qwen_503_is_not_a_loading_success(body, monkeypatch):
    monkeypatch.setattr(
        local_services, "_http_request",
        lambda *_args, **_kwargs: (503, {"content-type": "application/json"}, body),
    )

    with pytest.raises(local_services.PersonalLocalServicesError) as error:
        local_services._probe_qwen()

    assert error.value.code == "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH"


def test_aktools_reuse_requires_version_and_original_mcp_server_identity(monkeypatch):
    calls = []

    def request(port, method, path, *, body=None, **_kwargs):
        calls.append((port, method, path, body))
        if method == "GET":
            return 200, {"content-type": "application/json"}, b'{"at_current_version":"0.1.5"}'
        message = json.loads(body.decode("utf-8"))
        if message.get("method") == "initialize":
            response = {
                "jsonrpc": "2.0",
                "id": message["id"],
                "result": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "serverInfo": {"name": "AKTools", "version": "0.1.5"},
                },
            }
            return 200, {"content-type": "application/json"}, json.dumps(response).encode("utf-8")
        return 202, {}, b""

    monkeypatch.setattr(local_services, "_http_request", request)

    assert local_services._probe_aktools("0.1.5") is True
    assert [(port, method, path) for port, method, path, _body in calls] == [
        (18999, "GET", "/version"),
        (18999, "POST", "/mcp"),
        (18999, "POST", "/mcp"),
    ]


def test_aktools_mcp_http_success_without_original_identity_is_rejected(monkeypatch):
    def request(_port, method, _path, *, body=None, **_kwargs):
        if method == "GET":
            return 200, {}, b'{"at_current_version":"0.1.5"}'
        message = json.loads(body.decode("utf-8"))
        response = {
            "jsonrpc": "2.0",
            "id": message["id"],
            "result": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "serverInfo": {"name": "not-AKTools", "version": "0.1.5"},
            },
        }
        return 200, {}, json.dumps(response).encode("utf-8")

    monkeypatch.setattr(local_services, "_http_request", request)

    with pytest.raises(local_services.PersonalLocalServicesError) as error:
        local_services._probe_aktools("0.1.5")

    assert error.value.code == "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH"


def test_log_path_rejects_root_escape_before_creating_external_directory(tmp_path):
    root = _build_root(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    tools_link = root / "tools"
    junction = False
    try:
        tools_link.symlink_to(outside, target_is_directory=True)
    except OSError as symlink_error:
        if os.name != "nt":
            pytest.skip(f"directory symlinks are unavailable: {type(symlink_error).__name__}")
        result = subprocess.run(
            ["cmd.exe", "/d", "/c", "mklink", "/J", str(tools_link), str(outside)],
            capture_output=True, text=True, check=False,
        )
        if result.returncode != 0:
            pytest.skip(
                "directory symlink/junction creation unavailable: "
                f"{result.stderr or result.stdout or type(symlink_error).__name__}"
            )
        junction = True

    try:
        paths = local_services._resolve_paths(root)
        with pytest.raises(local_services.PersonalLocalServicesError) as error:
            local_services._log_path(paths, "qwen")

        assert error.value.code == "PERSONAL_LOCAL_SERVICE_LOG_UNAVAILABLE"
        assert not (outside / "personal-local-services").exists()
    finally:
        if junction:
            os.rmdir(tools_link)
        else:
            tools_link.unlink(missing_ok=True)


@pytest.mark.skipif(os.name != "nt", reason="requires Windows Job Object launch semantics")
def test_suspended_child_is_assigned_before_resume_and_job_closes_its_tree(tmp_path, monkeypatch):
    events = []

    class Process:
        _handle = 101
        returncode = None

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            events.append(("wait", timeout))
            self.returncode = 0
            return 0

        def kill(self):
            events.append("kill")
            self.returncode = 1

    class Job:
        _assigned = False

        def assign(self, process):
            assert process._handle == 101
            events.append("assign")
            self._assigned = True

        def terminate_and_wait(self):
            events.append("terminate-tree")

        def close(self):
            events.append("close-job")

    job = Job()
    monkeypatch.setattr(
        local_services._WindowsProcessTreeJob, "create", classmethod(lambda _cls: job),
    )
    process = Process()

    def popen(_argv, **kwargs):
        events.append("spawn-suspended")
        assert kwargs["creationflags"] & 0x00000004
        assert kwargs["creationflags"] & getattr(subprocess, "CREATE_NO_WINDOW", 0)
        assert kwargs["shell"] is False
        return process

    monkeypatch.setattr(local_services.subprocess, "Popen", popen)
    monkeypatch.setattr(local_services, "_resume_suspended_process", lambda _process: events.append("resume"))

    tree = local_services._launch_owned_process(
        name="aktools", argv=["python.exe", "-m", "uvicorn"],
        cwd=tmp_path, environment={}, log_path=tmp_path / "service.log",
    )
    assert events[:3] == ["spawn-suspended", "assign", "resume"]

    tree.close()

    assert events[3:] == ["terminate-tree", ("wait", 5.0), "close-job"]


def test_default_cli_preserves_profile_and_forwards_explicit_service_root(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    service_root = _build_root(tmp_path)
    received = []
    monkeypatch.setattr(
        desktop, "_run_background_desktop",
        lambda **kwargs: received.append(kwargs),
    )

    desktop.main([
        "--profile-root", str(profile),
        "--personal-local-services-root", str(service_root),
    ])

    assert len(received) == 1
    assert received[0]["profile_root"] == profile
    assert received[0]["personal_local_services_root"] == service_root


def test_background_host_reopen_command_preserves_both_explicit_roots(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    service_root = _build_root(tmp_path)
    monkeypatch.setattr(sys, "frozen", False, raising=False)

    command = desktop._host_launch_command(
        profile, personal_local_services_root=service_root,
    )

    assert command[0] == sys.executable
    assert "--profile-root" in command
    assert str(profile.absolute()) in command
    assert "--personal-local-services-root" in command
    assert str(service_root.absolute()) in command


@pytest.mark.parametrize("navigation_interrupted", [False, True], ids=["normal", "early-confirm"])
def test_new_background_host_keeps_owned_services_until_host_exit(
    tmp_path, monkeypatch, navigation_interrupted,
):
    import aq_next.paper_background_host as background_host
    import aq_next.paper_bootstrap as paper_bootstrap
    import aq_next.persistence.profile_lease as profile_lease_module
    from aq_next.windows_webview2 import NativeWebView2Error

    profile = tmp_path / "profile"
    profile.mkdir()
    service_root = _build_root(tmp_path)
    events = []
    host_closed = threading.Event()
    cleanup_started = threading.Event()
    cleanup_release = threading.Event()
    run_returned = threading.Event()
    run_errors = []
    lease = SimpleNamespace(profile_root=profile, closed=False)
    backend_arguments = {}
    published_urls = []
    foreground_urls = []

    class Registry:
        def __init__(self, _root):
            pass

        def lookup(self, *, opener):
            return None

        def publish(self, _url, *, instance_id):
            published_urls.append(_url)
            events.append("host-published")
            return SimpleNamespace(url="http://127.0.0.1:12345/", instance_id=instance_id)

        def remove_if_owned(self, *, instance_id):
            events.append("registry-removed")

    class Application:
        def restore_marker_status(self):
            return "ABSENT"

        def control_paper_application(self, **_kwargs):
            pytest.fail("externally confirmed exit must not issue a second STOP")

    application = Application()

    class Journal:
        def __init__(self, _record):
            pass

    class Owner:
        def host_exit_status(self):
            if host_closed.is_set():
                if navigation_interrupted:
                    if threading.current_thread().name == "aqn-background-host-exit-monitor":
                        return {"state": "HTTP_DRAINING"}
                    if "owner-draining" not in events:
                        events.append("owner-draining")
                        return {"state": "HTTP_DRAINING"}
                if not lease.closed:
                    lease.closed = True
                    events.append("owner-closed")
                return {"state": "CLOSED"}
            return {"state": "READY"}

    owner = Owner()
    backend = SimpleNamespace(
        url="http://127.0.0.1:12345/",
        server=SimpleNamespace(RequestHandlerClass=type("Handler", (), {})),
    )

    class FakeServices:
        def __init__(self, root):
            self.root = Path(root)
            events.append("services-created")

        def ensure(self, *, start_missing):
            assert start_missing is True
            events.append("services-started")

        def close(self):
            assert lease.closed is True
            events.append("services-close-started")
            cleanup_started.set()
            if not cleanup_release.wait(2.0):
                raise AssertionError("test did not release controlled service cleanup")
            events.append("services-closed")

    class EventHook:
        def __iadd__(self, callback):
            self.callback = callback
            return self

    class Window:
        events = SimpleNamespace(closing=EventHook())

        def destroy(self):
            events.append("window-destroyed")

    class Webview:
        __name__ = "controlled-webview"
        __aq_next_backend__ = "win32-webview2" if navigation_interrupted else None
        settings = {}

        def start(self):
            events.append("webview-started")
            host_closed.set()
            if navigation_interrupted:
                raise NativeWebView2Error("Loopback navigation failed", code="WEBVIEW2_NAVIGATION_FAILED")

    class HostPreferences:
        def __init__(self, _application, launch_command):
            events.append(("restart-command", launch_command))

        def start(self):
            events.append("preferences-started")

    monkeypatch.setattr(background_host, "BackgroundHostRegistry", Registry)
    monkeypatch.setattr(background_host, "BackgroundHostPreferences", HostPreferences)
    monkeypatch.setattr(background_host, "HostTransitionJournal", Journal)
    monkeypatch.setattr(
        background_host, "WindowsHostTransitionMonitor",
        lambda _journal: SimpleNamespace(start=lambda: None, close=lambda: None),
    )
    monkeypatch.setattr(
        desktop, "_request_background_host_exit",
        lambda *_args: pytest.fail("externally confirmed exit must not retry over closed HTTP"),
    )
    monkeypatch.setattr(
        desktop, "_host_exit_notice",
        lambda *_args: pytest.fail("externally confirmed exit must not show a failure dialog"),
    )
    monkeypatch.setattr(
        profile_lease_module.ProfileLease, "acquire",
        classmethod(lambda _cls, _root: (events.append("lease-acquired"), lease)[1]),
    )
    monkeypatch.setattr(paper_bootstrap, "require_issued_bootstrap_application", lambda value: value)
    monkeypatch.setattr(
        desktop, "_default_application_factory",
        lambda _lease: (events.append("application-created"), application)[1],
    )
    monkeypatch.setattr(local_services, "PersonalLocalServices", FakeServices)
    monkeypatch.setattr(desktop, "_load_webview", lambda: Webview())
    monkeypatch.setattr(desktop, "wait_until_ready", lambda *_args, **_kwargs: None)
    def start_host_exit_backend(**kwargs):
        backend_arguments.update(kwargs)
        return backend, owner

    monkeypatch.setattr(desktop, "start_host_exit_backend", start_host_exit_backend)
    monkeypatch.setattr(desktop, "_configure_host_downloads", lambda _host: None)
    monkeypatch.setattr(desktop, "_background_menu", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(desktop, "_safe_host_exit_callback", lambda *_args, **_kwargs: lambda: {})
    def create_host_window(*_args, **kwargs):
        foreground_urls.append(kwargs["url"])
        return Window()

    monkeypatch.setattr(desktop, "_create_host_window", create_host_window)

    def run_background_host():
        try:
            desktop._run_background_desktop(
                profile_root=profile,
                opener=lambda *_args, **_kwargs: None,
                sleeper=lambda _seconds: None,
                personal_local_services_root=service_root,
            )
        except BaseException as exc:
            run_errors.append(exc)
        finally:
            run_returned.set()

    host_thread = threading.Thread(target=run_background_host)
    host_thread.start()
    assert cleanup_started.wait(2.0)
    assert not run_returned.wait(0.05)
    cleanup_release.set()
    host_thread.join(timeout=2.0)
    assert not host_thread.is_alive()
    assert run_errors == []
    assert published_urls == [backend.url]
    assert foreground_urls == [backend.url + "?mode=paper"]

    assert events.index("lease-acquired") < events.index("services-started")
    assert events.index("services-started") < events.index("application-created")
    assert events.index("webview-started") < events.index("registry-removed")
    assert events.index("registry-removed") < events.index("services-closed")
    assert events.index("owner-closed") < events.index("services-closed")
    restart = next(event[1] for event in events if isinstance(event, tuple) and event[0] == "restart-command")
    assert "--personal-local-services-root" in restart
    assert str(service_root.absolute()) in restart
    restored = []
    monkeypatch.setattr(
        desktop, "_launch_restored_profile_target",
        lambda target, *, personal_local_services_root: restored.append(
            (target, personal_local_services_root),
        ),
    )
    backend_arguments["target_launcher"](profile / "restored")
    assert restored == [(profile / "restored", service_root)]

