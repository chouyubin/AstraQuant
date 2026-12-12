"""Windows desktop host for the local QuantVista UI.

Importing this module is deliberately side-effect free. Web resources are
created only after the host has acquired the profile lease.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import socket
import socketserver
import sys
import threading
import time
from typing import Any, Callable
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import urlopen


HOST = "127.0.0.1"
WINDOW_TITLE = "QuantVista — 模拟交易"
_QA_STARTUP_PHASE = "desktop_main"


def _qa_diagnostics_enabled() -> bool:
    return getattr(sys, "_aqn_qa_package", False) is True


def _qa_write_startup_diagnostic(
    event: str, *, phase: str, error: BaseException | None = None, state: str | None = None,
) -> None:
    if not _qa_diagnostics_enabled():
        return
    writer = getattr(sys, "_aqn_qa_startup_diagnostic", None)
    if not callable(writer):
        return
    try:
        writer(event, phase=phase, error=error, state=state)
    except Exception:
        # QA diagnostics must never alter desktop startup behavior.
        return


def _qa_startup_stage(phase: str) -> None:
    if not _qa_diagnostics_enabled():
        return
    global _QA_STARTUP_PHASE
    _QA_STARTUP_PHASE = phase if re.fullmatch(r"[a-z0-9_]{1,64}", phase) else "unknown"
    _qa_write_startup_diagnostic("phase", phase=_QA_STARTUP_PHASE)


@contextmanager
def _qa_desktop_startup_diagnostics():
    if not _qa_diagnostics_enabled():
        yield
        return
    global _QA_STARTUP_PHASE
    previous_phase = _QA_STARTUP_PHASE
    _QA_STARTUP_PHASE = "desktop_main"
    _qa_write_startup_diagnostic("startup", phase=_QA_STARTUP_PHASE, state="begin")
    try:
        yield
    except Exception as error:
        _qa_write_startup_diagnostic("exception", phase=_QA_STARTUP_PHASE, error=error)
        _qa_write_startup_diagnostic("startup", phase=_QA_STARTUP_PHASE, state="failed")
        raise
    else:
        _qa_write_startup_diagnostic("startup", phase="desktop_main", state="complete")
    finally:
        _QA_STARTUP_PHASE = previous_phase


def _paper_workbench_url(base_url: str) -> str:
    """Select the same-origin Paper workbench document without starting it."""
    parsed = urlsplit(base_url)
    if (parsed.scheme != "http" or parsed.hostname != HOST or parsed.port is None
            or parsed.username or parsed.password or parsed.path not in {"", "/"}
            or parsed.query not in {"", "mode=paper"} or parsed.fragment):
        raise ValueError("PAPER_WORKBENCH_URL_INVALID")
    return f"http://{parsed.netloc}/?mode=paper"


class DesktopLifecycleError(RuntimeError):
    """Close failed after a locally acquired lease; expose it for retry."""

    def __init__(self, cause: BaseException, *, lease: Any, backend: Any, application: Any) -> None:
        super().__init__(str(cause))
        self.lease = lease
        self.backend = backend
        self.application = application


class DrainingHTTPServer(ThreadingHTTPServer):
    """Stop incomplete requests on close, while draining validated operations."""

    def __init__(self, *args, **kwargs):
        self._request_lock = threading.Lock()
        self._requests = set()
        self._request_threads: set[threading.Thread] = set()
        self._closing = False
        super().__init__(*args, **kwargs)

    def process_request(self, request, client_address):
        with self._request_lock:
            if self._closing:
                self.shutdown_request(request)
                return
            self._requests.add(request)
            # Mirror ThreadingMixIn.process_request, registering the exact
            # request Thread before start so a Host close cannot miss a
            # just-accepted/unclassified handler.
            if self.block_on_close:
                vars(self).setdefault("_threads", socketserver._Threads())
            thread = threading.Thread(
                target=self._tracked_process_request_thread,
                args=(request, client_address),
            )
            thread.daemon = self.daemon_threads
            self._request_threads.add(thread)
            if self.block_on_close:
                self._threads.append(thread)
        try:
            thread.start()
        except BaseException:
            with self._request_lock:
                self._requests.discard(request)
                self._request_threads.discard(thread)
                threads = getattr(self, "_threads", None)
                if threads is not None:
                    try:
                        threads.remove(thread)
                    except ValueError:
                        pass
            self.shutdown_request(request)
            raise

    def _tracked_process_request_thread(self, request, client_address):
        try:
            self.process_request_thread(request, client_address)
        finally:
            with self._request_lock:
                self._requests.discard(request)

    def get_request(self):
        request, address = super().get_request()
        # Winsock does not always interrupt an already blocked recv on SHUT_RD.
        # A finite socket timeout is the fallback until that read unwinds.
        request.settimeout(1)
        return request, address

    def process_request_thread(self, request, client_address):
        # Kept as a compatibility override for subclasses which call it
        # directly; process_request uses the tracked wrapper above.
        try:
            return super().process_request_thread(request, client_address)
        finally:
            with self._request_lock:
                self._requests.discard(request)

    def actual_request_threads(self) -> tuple[threading.Thread, ...]:
        """Return exact still-live handler Thread objects, pruning only dead ones."""
        with self._request_lock:
            # A registered but not-yet-started Thread is an in-flight accept,
            # not a dead handler. It remains visible until start or rollback.
            live = tuple(
                thread for thread in self._request_threads
                if thread.is_alive() or thread.ident is None
            )
            self._request_threads.intersection_update(live)
            return live

    def server_close(self):
        # Backend.close first stops and joins the accepting loop. Interrupt only
        # incoming reads: a validated action may still finish and send its reply.
        with self._request_lock:
            self._closing = True
            active = tuple(self._requests)
        for request in active:
            try:
                request.shutdown(socket.SHUT_RD)
            except OSError:
                pass  # The request may already have completed and closed.
        super().server_close()
        personal_weixin = getattr(self.RequestHandlerClass, "_aqn_personal_weixin", None)
        if personal_weixin is not None and not personal_weixin.close():
            raise RuntimeError("PERSONAL_WEIXIN_SHUTDOWN_BUSY")


@dataclass
class Backend:
    """Owns only the HTTP server; Paper state remains with its issued owner."""

    server: ThreadingHTTPServer
    thread: threading.Thread
    url: str
    _close_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _closed: bool = field(default=False, init=False, repr=False)
    _drained: bool = field(default=False, init=False, repr=False)
    _host_exit_owner: Any = field(default=None, init=False, repr=False)

    def close(self) -> None:
        """Stop this backend and wait briefly for its serving thread to exit."""
        handler_owner = getattr(
            getattr(self.server, "RequestHandlerClass", None),
            "_aqn_host_exit_owner", None,
        )
        if self._host_exit_owner is not None or handler_owner is not None:
            # A Host-exit-capable Backend may stop accepting only after the
            # issued owner has flushed the explicit confirmation response and
            # joined that handler.  Keep this legacy convenience method for
            # ordinary Backends, but do not let it bypass the Host lifecycle.
            from aq_next.paper_host_lifecycle import HostExitError
            raise HostExitError("PAPER_HOST_EXIT_CONFIRM_REQUIRED")
        with self._close_lock:
            if self._closed:
                return
            try:
                self.server.shutdown()
                self.thread.join(timeout=5)
                self.server.server_close()
            except BaseException:
                # Do not consume the only close attempt: callers holding the
                # lease can retry the drain after a transient server failure.
                raise
            self._closed = True
            self._drained = True


def _default_application_factory(profile_lease: Any) -> Any:
    from aq_next.paper_bootstrap import create_bootstrap_application

    return create_bootstrap_application(profile_lease.profile_root, profile_lease)


def _load_webview() -> Any:
    if os.name == "nt":
        import importlib

        selected = os.environ.get("AQ_NEXT_DESKTOP_BACKEND", "win32-webview2").strip().lower()
        if selected not in {"", "win32-webview2"}:
            raise RuntimeError(
                "Windows desktop backend must be the native win32-webview2 host; "
                f"unsupported selection: {selected}"
            )
        try:
            host = importlib.import_module("aq_next.windows_webview2")
            host.preflight()
        except Exception as exc:
            raise RuntimeError(
                "Windows desktop runtime could not load. Check the installed "
                "Microsoft Edge WebView2 Runtime and deployed WebView2Loader.dll."
            ) from exc
        return host
    try:
        import webview
    except ImportError as exc:
        raise RuntimeError(
            "Desktop host dependency is missing. Install packaging/desktop_requirements.txt."
        ) from exc
    return webview


def _is_native_webview2_host(host: Any) -> bool:
    return getattr(host, "__aq_next_backend__", None) == "win32-webview2"


def _configure_host_downloads(host: Any) -> None:
    # pywebview uses this switch for its save-dialog integration. The native
    # Win32 host has no corresponding setting and must not pretend otherwise.
    if not _is_native_webview2_host(host):
        host.settings["ALLOW_DOWNLOADS"] = True


def _create_host_window(
    host: Any, *, profile_root: str | Path, title: str, url: str,
    width: int = 1280, height: int = 820, min_size: tuple[int, int] = (960, 640),
    menu: list[Any] | None = None,
    tray_exit_callback: Callable[[], Any] | None = None,
) -> Any:
    options: dict[str, Any] = {
        "width": width, "height": height, "min_size": min_size,
    }
    if menu is not None:
        options["menu"] = menu
    if _is_native_webview2_host(host):
        options["user_data_folder"] = Path(profile_root).expanduser().absolute() / "webview2-user-data"
        if tray_exit_callback is not None:
            options["tray_exit_callback"] = tray_exit_callback
    return host.create_window(title, url, **options)


def start_backend(
    *,
    handler: type[Any] | None = None,
    server_factory: Callable[..., ThreadingHTTPServer] = DrainingHTTPServer,
) -> Backend:
    """Start an isolated loopback server on an OS-assigned port."""
    if handler is None:
        raise RuntimeError("PROFILE_BOUND_HANDLER_REQUIRED")
    server = server_factory((HOST, 0), handler)
    server._aqn_desktop = True
    # Close must drain accepted requests before the caller releases its session.
    # Daemon request threads are excluded from ThreadingMixIn.server_close().
    server.daemon_threads = False
    server.block_on_close = True
    thread = threading.Thread(target=server.serve_forever, name="aq-next-backend", daemon=True)
    try:
        port = server.server_address[1]
        refresh = getattr(handler, "refresh_personal_weixin_connection", None)
        if refresh is not None:
            refresh(port)
        thread.start()
        return Backend(server=server, thread=thread, url=f"http://{HOST}:{port}/")
    except BaseException:
        server.server_close()
        raise


def start_host_exit_backend(
    *, bootstrap: Any, profile_lease: Any, background_instance_id: str | None = None,
    host_preferences_service: Any | None = None, target_launcher: Callable[[Path], Any] | None = None,
) -> tuple[Backend, Any]:
    """Build one explicitly issued Host-exit-capable backend.

    The normal ``run_desktop()`` entry uses this owner path through
    ``_run_background_desktop``. ``web.main`` remains a separate browser
    service with process-scoped shutdown. The handler, owner, server, Backend,
    and still-unstarted serve Thread are bound before the first request runs.
    """
    from aq_next.paper_host_lifecycle import (
        _BACKEND_BINDER,
        _HOST_OWNER_ISSUER,
        _issue_host_exit_owner,
    )
    from aq_next.web import handler_for_bootstrap

    owner = _issue_host_exit_owner(bootstrap, profile_lease, _issuer=_HOST_OWNER_ISSUER)
    if host_preferences_service is not None:
        owner.bind_host_preferences(host_preferences_service)
    handler = handler_for_bootstrap(
        bootstrap, host_owner=owner, target_launcher=target_launcher,
    )
    if background_instance_id is not None:
        from aq_next.paper_background_host import bind_identity_handler
        from aq_next.profile_backup_http import restore_status_for_bootstrap

        handler = bind_identity_handler(
            handler,
            profile_root=profile_lease.profile_root,
            instance_id=background_instance_id,
            restore_status_provider=lambda: restore_status_for_bootstrap(bootstrap),
        )
    server = DrainingHTTPServer((HOST, 0), handler)
    server._aqn_desktop = True
    server.daemon_threads = False
    server.block_on_close = True
    thread = threading.Thread(target=server.serve_forever, name="aq-next-host-backend", daemon=True)
    backend = Backend(server=server, thread=thread, url=f"http://{HOST}:{server.server_address[1]}/")
    backend._host_exit_owner = owner
    try:
        owner._bind_backend(backend, _binder=_BACKEND_BINDER)
        handler.refresh_personal_weixin_connection(server.server_address[1])
        thread.start()
    except BaseException:
        try:
            if thread.ident is not None:
                try:
                    server.shutdown()
                finally:
                    thread.join(timeout=5.0)
        finally:
            server.server_close()
            raise
    return backend, owner


def _background_menu(host: Any, on_safe_exit: Callable[[], None]) -> list[Any]:
    """Expose the explicit Host-exit protocol on every native foreground."""
    Menu = getattr(host, "Menu", None)
    MenuAction = getattr(host, "MenuAction", None)
    if Menu is None or MenuAction is None:
        try:
            from webview.menu import Menu, MenuAction
        except ImportError as exc:
            raise RuntimeError("Desktop host menu dependency is missing") from exc
    return [Menu("Paper", [MenuAction("安全退出并关闭后台…", on_safe_exit)])]


def _native_confirm_host_exit() -> bool:
    if os.name == "nt":
        try:
            import ctypes

            result = ctypes.windll.user32.MessageBoxW(
                None,
                "退出并按当前 PAUSE/STOP 状态安全关闭 Paper 后台？\n\n"
                "后台安全关闭后才会关闭窗口。选择“否”将取消退出，后台保持原状态。",
                "QuantVista",
                0x00000004 | 0x00000020 | 0x00000100,  # YESNO | QUESTION | DEFBUTTON2
            )
            return result == 6
        except (AttributeError, OSError):
            return False
    return False


def _host_exit_notice(result: dict[str, Any]) -> None:
    reason = result.get("reason_code")
    state = result.get("state")
    host_services = result.get("host_services")
    source = host_services.get("source") if type(host_services) is dict else None
    source_label = {
        "strategy_optimization": "策略优化通知", "risk_policy": "风险通知",
        "team_recovery": "团队恢复通知", "research_followup": "研究跟进通知",
        "close_available": "清仓结果通知",
    }.get(source if type(source) is str else None, "通知来源")
    if reason == "PAPER_BACKGROUND_CONNECTION_UNAVAILABLE":
        message = "暂时无法连接原后台，窗口将保持打开。请稍后重试；连接超时不会触发关闭后台或重新开户。"
    elif reason in {
        "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE", "HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE",
        "HOST_NOTIFICATION_WORKER_ACTIVE", "HOST_SERVICES_OPERATION_ACTIVE",
    }:
        pending = ({
            "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE": f"{source_label}读取尚未返回",
            "HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE": "已领取的通知正在完成投递回执",
            "HOST_NOTIFICATION_WORKER_ACTIVE": "通知工作线程尚未结束",
            "HOST_SERVICES_OPERATION_ACTIVE": "后台服务仍有操作未完成",
        })[reason]
        action = "可稍后再次选择安全退出。" if result.get("can_retry") is True else "请等待当前操作返回并查看退出状态。"
        message = f"安全退出尚未完成：{pending}。账户仍由原后台持有，不会强制关闭。{action}"
    elif state == "BLOCKED_PRECONDITION":
        message = "后台保持运行。请先在界面暂停运行，再选择“安全退出并关闭后台”。"
    else:
        message = f"安全退出尚未完成（{state or 'UNKNOWN'}；{reason or '状态未知'}）。后台保留原状态，可稍后重试。"
    if os.name == "nt":
        try:
            import ctypes

            ctypes.windll.user32.MessageBoxW(None, message, "QuantVista", 0x00000030)
            return
        except (AttributeError, OSError):
            pass
    import sys

    print(message, file=sys.stderr)


def _request_background_host_exit(url: str, csrf_token: object) -> dict[str, Any]:
    from aq_next.paper_background_host import request_safe_host_exit

    return request_safe_host_exit(url, csrf_token if isinstance(csrf_token, str) else "")


def _safe_host_exit_callback(
    window_ref: dict[str, Any],
    request: Callable[[], dict[str, Any]],
) -> Callable[[], None]:
    """Keep the UI responsive while the original HostExitOwner drains work."""
    lock = threading.Lock()
    in_progress = False

    def release_request() -> None:
        nonlocal in_progress
        with lock:
            in_progress = False

    def notify_failure(result: dict[str, Any]) -> None:
        window = window_ref.get("window")
        if window is not None:
            try:
                window.show()
            except Exception:
                pass
        _host_exit_notice(result)

    def callback() -> None:
        nonlocal in_progress
        if window_ref.get("window") is None:
            return
        with lock:
            if in_progress:
                return
            in_progress = True
        try:
            confirmed = _native_confirm_host_exit()
        except Exception:
            release_request()
            notify_failure({
                "state": "UNAVAILABLE",
                "reason_code": "PAPER_HOST_EXIT_CONFIRMATION_UNAVAILABLE",
            })
            return
        if not confirmed:
            release_request()
            return

        def perform_request() -> None:
            try:
                try:
                    result = request()
                    if type(result) is not dict:
                        result = {
                            "state": "UNAVAILABLE",
                            "reason_code": "PAPER_HOST_EXIT_STATUS_INVALID",
                        }
                except Exception:
                    result = {
                        "state": "UNAVAILABLE",
                        "reason_code": "PAPER_HOST_EXIT_CONTROL_UNAVAILABLE",
                    }
                if result.get("state") not in {"HTTP_DRAINING", "CLOSED"}:
                    notify_failure(result)
            finally:
                release_request()

        worker = threading.Thread(
            target=perform_request,
            name="aqn-safe-host-exit-request",
            daemon=False,
        )
        try:
            worker.start()
        except Exception:
            release_request()
            notify_failure({
                "state": "UNAVAILABLE",
                "reason_code": "PAPER_HOST_EXIT_WORKER_UNAVAILABLE",
            })

    return callback


def _background_window_close_callback(
    window: Any,
    safe_exit: Callable[[], None],
    permit_native_close: threading.Event,
) -> Callable[..., bool]:
    """Keep a foreground available until the original Host finishes draining."""
    def on_closing(*_args: Any, **_kwargs: Any) -> bool:
        if permit_native_close.is_set():
            return True
        # Tray setup happens after window creation and can fail again after
        # Explorer restarts. Only a currently registered icon can reopen a
        # hidden window; absent or unknown state must retain the foreground.
        if getattr(window, "tray_available", False) is True:
            try:
                window.hide()
            except Exception:
                pass
        else:
            safe_exit()
        # Confirmation cancellation, a blocked exit, and HTTP_DRAINING all
        # retain the window. The existing owner/attach monitor permits final
        # destruction only when the backend has actually closed.
        return False

    return on_closing


def _destroy_background_window(window: Any, window_loop_stopped: threading.Event) -> None:
    if _is_native_webview2_host(getattr(window, "_aqn_host_module", None)):
        # The exit owner can finish before the Win32 message target exists.
        # NativeWindow.destroy() does nothing until it has an HWND.
        while window.hwnd is None:
            if window_loop_stopped.wait(0.05):
                return
        if window_loop_stopped.is_set():
            return
    try:
        window.destroy()
    except Exception:
        pass


def _background_process_has_exited(process_id: object) -> bool:
    """Require positive process-exit evidence, preserving UI on query errors."""
    if type(process_id) is not int or not 1 <= process_id <= 0xFFFFFFFF:
        return False
    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
            kernel32.WaitForSingleObject.restype = wintypes.DWORD
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            kernel32.CloseHandle.restype = wintypes.BOOL
            handle = kernel32.OpenProcess(0x00100000, False, process_id)  # SYNCHRONIZE
            if not handle:
                return ctypes.get_last_error() == 87  # ERROR_INVALID_PARAMETER: no such PID
            try:
                return kernel32.WaitForSingleObject(handle, 0) == 0  # WAIT_OBJECT_0
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(process_id, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


def _window_csrf_token(
    window: Any, *, base_url: str | None = None,
    opener: Callable[..., Any] = urlopen,
) -> str | None:
    if _is_native_webview2_host(getattr(window, "_aqn_host_module", None)) and base_url:
        try:
            parsed = urlsplit(base_url)
            if (parsed.scheme != "http" or parsed.hostname != HOST or parsed.port is None
                    or parsed.username is not None or parsed.password is not None):
                return None
            if not base_url.endswith("/"):
                base_url += "/"
            with opener(base_url + "workbench.js", timeout=2.0) as response:
                if getattr(response, "status", 200) != 200:
                    return None
                prefix = response.read(1024).split(b"\n", 1)[0].decode("utf-8", errors="strict")
            match = re.fullmatch(r'window\.__AQN_TOKEN=("[^"\r\n]*");', prefix)
            return json.loads(match.group(1)) if match else None
        except Exception:
            return None
    evaluate = getattr(window, "evaluate_js", None)
    if not callable(evaluate):
        return None
    try:
        token = evaluate("window.__AQN_TOKEN")
    except Exception:
        return None
    return token if isinstance(token, str) and token else None


def _attach_foreground_window(
    *,
    webview_module: Any,
    profile_root: str | Path,
    base_url: str,
    registry: Any,
    record: Any,
    opener: Callable[..., Any],
) -> None:
    """Open a foreground view on an already-owned backend without a Lease."""
    _configure_host_downloads(webview_module)
    window_ref: dict[str, Any] = {}
    exit_draining = threading.Event()

    def request_attached_exit() -> dict[str, Any]:
        result = _request_background_host_exit(
            base_url,
            _window_csrf_token(
                window_ref.get("window"), base_url=base_url, opener=opener,
            ),
        )
        if type(result) is dict and result.get("state") in {"HTTP_DRAINING", "CLOSED"}:
            exit_draining.set()
        return result

    safe_exit = _safe_host_exit_callback(window_ref, request_attached_exit)

    menu = _background_menu(webview_module, safe_exit)
    window = _create_host_window(
        webview_module, profile_root=profile_root, title=WINDOW_TITLE,
        url=_paper_workbench_url(base_url), menu=menu, tray_exit_callback=safe_exit,
    )
    window._aqn_host_module = webview_module
    window_ref["window"] = window
    stopped = threading.Event()
    permit_native_close = threading.Event()
    window.events.closing += _background_window_close_callback(
        window, safe_exit, permit_native_close,
    )

    def observe_host() -> None:
        failures = 0
        while not stopped.wait(0.25):
            current = registry.lookup(opener=opener)
            if current is not None and current.instance_id == record.instance_id:
                failures = 0
                continue
            failures += 1
            if failures >= 3:
                # Discovery also fails on transient HTTP/metadata errors.
                # Never treat those as permission to remove the foreground
                # while the original owner may still hold its profile Lease.
                if _background_process_has_exited(record.process_id):
                    permit_native_close.set()
                    _destroy_background_window(window, stopped)
                    return
                if failures == 3 and not exit_draining.is_set():
                    try:
                        window.show()
                    except Exception:
                        pass
                    _host_exit_notice({
                        "state": "UNAVAILABLE",
                        "reason_code": "PAPER_BACKGROUND_CONNECTION_UNAVAILABLE",
                    })

    monitor = threading.Thread(target=observe_host, name="aqn-background-attach-monitor", daemon=True)
    monitor.start()
    try:
        _qa_startup_stage("native_webview_start")
        webview_module.start()
    finally:
        stopped.set()
        monitor.join(timeout=1.0)


def _run_background_desktop(
    *, profile_root: str | Path | None, opener: Callable[..., Any], sleeper: Callable[[float], None],
    personal_local_services_root: str | Path | None = None,
) -> None:
    """Run the normal single-owner Paper desktop host in the background."""
    _qa_startup_stage("background_dependencies")
    from aq_next.paper_background_host import (
        BackgroundHostPreferences,
        BackgroundHostRegistry,
        HostTransitionJournal,
        WindowsHostTransitionMonitor,
        loopback_open,
        new_instance_id,
    )
    from aq_next.paper_bootstrap import require_issued_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
    from aq_next.runtime_paths import profile_dir

    _qa_startup_stage("profile_path_resolution")
    root = Path(profile_root) if profile_root is not None else profile_dir()
    registry = BackgroundHostRegistry(root)
    local_opener = loopback_open if opener is urlopen else opener
    _qa_startup_stage("webview_preflight")
    webview_module = _load_webview()
    _qa_startup_stage("background_host_lookup")
    record = registry.lookup(opener=local_opener)
    if record is not None:
        if personal_local_services_root is not None:
            from aq_next.personal_local_services import verify_personal_local_services

            verify_personal_local_services(personal_local_services_root)
        _attach_foreground_window(
            webview_module=webview_module,
            profile_root=root,
            base_url=record.url,
            registry=registry,
            record=record,
            opener=local_opener,
        )
        return

    _qa_startup_stage("profile_lease_acquire")
    try:
        lease = ProfileLease.acquire(root)
    except ProfileLeaseError as exc:
        if exc.code != "PROFILE_IN_USE":
            raise
        record = registry.wait_for(opener=local_opener, timeout=1.0)
        if record is None:
            raise
        if personal_local_services_root is not None:
            from aq_next.personal_local_services import verify_personal_local_services

            verify_personal_local_services(personal_local_services_root)
        _attach_foreground_window(
            webview_module=webview_module,
            profile_root=root,
            base_url=record.url,
            registry=registry,
            record=record,
            opener=local_opener,
        )
        return

    application = None
    host_preferences_service = None
    backend = None
    owner = None
    instance_id = new_instance_id()
    record_published = False
    host_exit_complete = threading.Event()
    window_loop_stopped = threading.Event()
    host_exit_lock = threading.Lock()
    host_closed_observed = False
    close_services_in_monitor = False
    monitor_started = False
    permit_native_close = threading.Event()
    transition_journal = None
    power_monitor = None
    native_ui_attempted = False
    personal_local_services = None
    service_cleanup_failures: list[BaseException] = []

    def close_owned_local_services() -> None:
        if personal_local_services is None:
            return
        try:
            personal_local_services.close()
        except BaseException as exc:
            service_cleanup_failures.append(exc)

    def stop_power_monitor() -> None:
        if power_monitor is None:
            return
        try:
            power_monitor.close()
        except Exception:
            pass

    try:
        _qa_startup_stage("paper_bootstrap")
        if personal_local_services_root is not None:
            from aq_next.personal_local_services import PersonalLocalServices

            personal_local_services = PersonalLocalServices(personal_local_services_root)
            personal_local_services.ensure(start_missing=True)
        created = _default_application_factory(lease)
        application = require_issued_bootstrap_application(created)
        restored_marker = application.restore_marker_status()
        if restored_marker == "ABSENT":
            host_preferences_service = BackgroundHostPreferences(
                application,
                _host_launch_command(
                    lease.profile_root,
                    personal_local_services_root=(
                        personal_local_services.root if personal_local_services is not None else None
                    ),
                ),
            )
            host_preferences_service.start()
        _qa_startup_stage("background_backend_start")
        backend, owner = start_host_exit_backend(
            bootstrap=application,
            profile_lease=lease,
            background_instance_id=instance_id,
            host_preferences_service=host_preferences_service,
            target_launcher=lambda target: _launch_restored_profile_target(
                target,
                personal_local_services_root=(
                    personal_local_services.root if personal_local_services is not None else None
                ),
            ),
        )
        wait_until_ready(backend.url, opener=local_opener, sleeper=sleeper)
        host_record = registry.publish(backend.url, instance_id=instance_id)
        transition_journal = HostTransitionJournal(host_record)
        # The exact ProfileLease is the channel used by the original
        # PaperApplication factory. Keep the journal process-local and bound
        # to the same lease that owns the existing account and scheduler.
        setattr(lease, "_aqn_host_transition_journal", transition_journal)
        # Bind lifecycle observations to this issued Bootstrap owner. The
        # Bootstrap projection remains useful for host diagnostics; the
        # Application consumes the same journal through the ProfileLease.
        setattr(application, "_host_transition_journal", transition_journal)
        if (
            restored_marker == "ABSENT"
            and os.name == "nt"
            and (_is_native_webview2_host(webview_module)
                 or getattr(webview_module, "__name__", None) == "webview")
        ):
            power_monitor = WindowsHostTransitionMonitor(transition_journal)
            power_monitor.start()
        record_published = True
        native_ui_attempted = _is_native_webview2_host(webview_module)
        _configure_host_downloads(webview_module)
        window_ref: dict[str, Any] = {}

        def request_safe_exit() -> dict[str, Any]:
            # This process owns the original HTTP handler. Native exit must
            # still work when the renderer has not loaded or stopped responding.
            handler = getattr(backend.server, "RequestHandlerClass", None)
            return _request_background_host_exit(
                backend.url,
                getattr(handler, "_aqn_csrf_token", None),
            )

        safe_exit = _safe_host_exit_callback(window_ref, request_safe_exit)

        menu = _background_menu(webview_module, safe_exit)
        _qa_startup_stage("native_window_create")
        window = _create_host_window(
            webview_module, profile_root=lease.profile_root,
            title=WINDOW_TITLE, url=_paper_workbench_url(backend.url), menu=menu,
            tray_exit_callback=safe_exit,
        )
        window_ref["window"] = window
        if native_ui_attempted:
            window._aqn_host_module = webview_module

        window.events.closing += _background_window_close_callback(
            window, safe_exit, permit_native_close,
        )

        def observe_explicit_exit() -> None:
            nonlocal host_closed_observed
            while not host_exit_complete.wait(0.25):
                try:
                    status = owner.host_exit_status()
                except Exception:
                    continue
                if status.get("state") != "CLOSED":
                    continue
                with host_exit_lock:
                    host_closed_observed = True
                    close_in_monitor = close_services_in_monitor
                registry.remove_if_owned(instance_id=instance_id)
                permit_native_close.set()
                host_exit_complete.set()
                _destroy_background_window(window, window_loop_stopped)
                if close_in_monitor:
                    close_owned_local_services()
                return

        monitor = threading.Thread(
            target=observe_explicit_exit,
            name="aqn-background-host-exit-monitor",
            daemon=True,
        )
        monitor.start()
        monitor_started = True
        try:
            _qa_startup_stage("native_webview_start")
            webview_module.start()
        finally:
            window_loop_stopped.set()
        # A native loop can return for reasons other than a user close.  Keep
        # the original owner alive and reconnectable until its explicit close
        # owner reports CLOSED.
        while not host_exit_complete.wait(0.25):
            pass
        monitor.join(timeout=1.0)
        stop_power_monitor()
        close_owned_local_services()
        if service_cleanup_failures:
            raise service_cleanup_failures[0]
        return
    except BaseException as exc:
        if owner is None:
            stop_power_monitor()
            if host_preferences_service is not None:
                try:
                    host_preferences_service.close(timeout_seconds=5.0)
                except Exception:
                    pass
            if application is not None:
                try:
                    application.close()
                except Exception:
                    pass
            try:
                lease.close()
            except Exception:
                pass
            close_owned_local_services()
            if service_cleanup_failures:
                try:
                    exc.add_note(
                        "Local service cleanup failed: "
                        f"{type(service_cleanup_failures[0]).__name__}"
                    )
                except AttributeError:
                    pass
            raise
        def read_owner_exit_state() -> str | None:
            if host_exit_complete.is_set():
                return "CLOSED"
            try:
                return owner.host_exit_status().get("state")
            except Exception:
                return None

        accepted_states = {"HTTP_DRAINING", "CLOSED"}
        # A fast external confirmation can close HTTP before WebView2's first
        # navigation, and before the desktop monitor has observed CLOSED.
        owner_state = read_owner_exit_state()
        exit_already_confirmed = owner_state in accepted_states
        if native_ui_attempted and application is not None and not exit_already_confirmed:
            try:
                application.control_paper_application(
                    command_key=f"native-ui-failure-stop:{instance_id}",
                    action="STOP",
                )
            except BaseException as stop_error:
                try:
                    exc.add_note(
                        "Native WebView2 failure STOP did not complete: "
                        f"{type(stop_error).__name__}: {stop_error}"
                    )
                except AttributeError:
                    pass
        if not host_exit_complete.is_set():
            result = None
            if not exit_already_confirmed:
                handler = getattr(backend.server, "RequestHandlerClass", None)
                csrf_token = getattr(handler, "_aqn_csrf_token", None)
                result = _request_background_host_exit(backend.url, csrf_token)
                if result.get("state") not in accepted_states:
                    owner_state = read_owner_exit_state()
                    exit_already_confirmed = owner_state in accepted_states
            if exit_already_confirmed or (result and result.get("state") in accepted_states):
                deadline = time.monotonic() + 32.0
                while time.monotonic() < deadline:
                    if read_owner_exit_state() == "CLOSED":
                        with host_exit_lock:
                            host_closed_observed = True
                        registry.remove_if_owned(instance_id=instance_id)
                        host_exit_complete.set()
                        break
                    time.sleep(0.05)
            elif result is not None and not host_exit_complete.is_set():
                _host_exit_notice(result)
            if not host_exit_complete.is_set():
                if record_published:
                    # Keep the live endpoint discoverable; a new foreground
                    # can attach to the still-owned backend and retry exit.
                    pass
                close_now = False
                with host_exit_lock:
                    if host_closed_observed or host_exit_complete.is_set():
                        close_now = True
                    elif monitor_started:
                        close_services_in_monitor = True
                if close_now:
                    close_owned_local_services()
                raise DesktopLifecycleError(
                    exc, lease=lease, backend=backend, application=application,
                ) from exc
        if host_exit_complete.is_set():
            stop_power_monitor()
            close_owned_local_services()
            if exit_already_confirmed and native_ui_attempted:
                from aq_next.windows_webview2 import NativeWebView2Error

                if isinstance(exc, NativeWebView2Error) and exc.code == "WEBVIEW2_NAVIGATION_FAILED":
                    if service_cleanup_failures:
                        raise service_cleanup_failures[0] from exc
                    return
            if service_cleanup_failures:
                try:
                    exc.add_note(
                        "Local service cleanup failed: "
                        f"{type(service_cleanup_failures[0]).__name__}"
                    )
                except AttributeError:
                    pass
        raise


def wait_until_ready(
    url: str,
    *,
    attempts: int = 50,
    delay: float = 0.1,
    opener: Callable[..., Any] = urlopen,
    sleeper: Callable[[float], None] = time.sleep,
) -> None:
    """Require the local backend health endpoint before displaying a window."""
    for _ in range(attempts):
        try:
            with opener(url + "health", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, URLError):
            pass
        sleeper(delay)
    raise RuntimeError("QuantVista backend did not become ready")


def _host_launch_command(
    profile_root: str | Path, *, personal_local_services_root: str | Path | None = None,
) -> list[str]:
    """Return argv that reopens this exact profile through the desktop entry."""
    import sys

    root = str(Path(profile_root).expanduser().absolute())
    executable = sys.executable
    if getattr(sys, "frozen", False):
        command = [executable, "--profile-root", root]
    else:
        command = [executable, "-m", "aq_next.desktop", "--profile-root", root]
    if personal_local_services_root is not None:
        command.extend((
            "--personal-local-services-root",
            str(Path(personal_local_services_root).expanduser().absolute()),
        ))
    return command


def _launch_restored_profile_target(
    profile_root: Path, *, personal_local_services_root: str | Path | None = None,
) -> Any:
    """Open one pending or owner-verifiable completed restore through Desktop."""
    import subprocess

    from aq_next.paper_background_host import BackgroundHostRegistry, loopback_open
    from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory
    from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker
    from aq_next.runtime_paths import user_data_dir

    try:
        profiles_root = (Path(user_data_dir()).expanduser().absolute() / "profiles").resolve(strict=True)
        assert_owned_directory(profiles_root)
        target = Path(profile_root).expanduser().absolute().resolve(strict=True)
        assert_owned_directory(target)
        if target.parent != profiles_root:
            raise ValueError("PROFILE_RESTORE_TARGET_INVALID")
        marker_status = verify_restore_pending_marker(target)
        if marker_status not in {"PENDING", "COMPLETED"}:
            raise ValueError("PROFILE_RESTORE_NOT_PENDING")
    except ValueError:
        raise
    except (OSError, PathGuardError) as exc:
        raise RuntimeError("PROFILE_RESTORE_TARGET_UNSAFE") from exc

    registry = BackgroundHostRegistry(target)
    existing = registry.lookup(opener=loopback_open, timeout=0.5)
    if existing is not None:
        return existing
    command = _host_launch_command(
        target, personal_local_services_root=personal_local_services_root,
    )
    options: dict[str, Any] = {
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
    }
    if os.name == "nt":
        options["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    subprocess.Popen(command, **options)
    record = registry.wait_for(
        opener=loopback_open, timeout=10.0,
    )
    if record is None:
        raise RuntimeError("PROFILE_RESTORE_TARGET_OPEN_UNAVAILABLE")
    return record


_UPGRADE_BUNDLE_REF = re.compile(
    r"(?:profile|preassembly)-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z"
)


def _upgrade_error_code(error: BaseException, fallback: str = "PROFILE_UPGRADE_PREPARE_FAILED") -> str:
    value = getattr(error, "code", None)
    if not isinstance(value, str):
        value = str(error)
    return value if re.fullmatch(r"[A-Z0-9_]{1,96}", value) else fallback


def _upgrade_profiles(explicit_roots: list[Path]) -> list[Path]:
    """Discover existing managed profiles without provisioning a new one."""
    from aq_next.runtime_paths import user_data_dir

    roots: dict[str, Path] = {}

    def add_existing(path: Path, *, required: bool) -> None:
        try:
            candidate = path.expanduser().absolute()
            from aq_next.persistence.path_guard import assert_owned_directory

            assert_owned_directory(candidate)
            resolved = candidate.resolve(strict=True)
            if not resolved.is_dir():
                raise RuntimeError("PROFILE_UPGRADE_PROFILE_INVALID")
            key = os.path.normcase(str(resolved))
            roots[key] = resolved
        except FileNotFoundError:
            if required:
                raise RuntimeError("PROFILE_UPGRADE_PROFILE_NOT_FOUND")

    for root in explicit_roots:
        add_existing(root, required=True)

    data_root = Path(user_data_dir()).expanduser().absolute()
    legacy_profile = data_root / "profile"
    if os.path.lexists(legacy_profile):
        add_existing(legacy_profile, required=True)

    catalog_path = data_root / "accounts.json"
    profiles_root = data_root / "profiles"
    catalog_exists = os.path.lexists(catalog_path)
    profiles_exist = os.path.lexists(profiles_root)
    if catalog_exists and not profiles_root.is_dir():
        raise RuntimeError("ACCOUNT_CATALOG_PROFILE_LAYOUT_UNAVAILABLE")
    if profiles_exist:
        if not profiles_root.is_dir():
            raise RuntimeError("ACCOUNT_CATALOG_PROFILE_LAYOUT_UNAVAILABLE")
        from aq_next.account_catalog import AccountCatalog

        catalog = AccountCatalog(data_root)
        for account in catalog.list_accounts():
            profile_name = account.get("profile_name")
            if not isinstance(profile_name, str) or not re.fullmatch(r"profile-[0-9a-f]{32}", profile_name):
                raise RuntimeError("ACCOUNT_CATALOG_METADATA_INVALID")
            add_existing(profiles_root / profile_name, required=True)

    return [roots[key] for key in sorted(roots)]


def _active_host_token(base_url: str, opener: Callable[..., Any]) -> str:
    from urllib.request import Request

    response = opener(
        Request(base_url.rstrip("/") + "/workbench.js"), timeout=5.0,
    )
    with response:
        raw = response.read(1024 * 1024 + 1)
        status = response.status
    if status != 200 or len(raw) > 1024 * 1024:
        raise RuntimeError("PROFILE_UPGRADE_HOST_TOKEN_UNAVAILABLE")
    first_line = raw.splitlines()[0] if raw else b""
    prefix = b"window.__AQN_TOKEN="
    if not first_line.startswith(prefix) or not first_line.endswith(b";"):
        raise RuntimeError("PROFILE_UPGRADE_HOST_TOKEN_UNAVAILABLE")
    try:
        token = json.loads(first_line[len(prefix):-1].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError("PROFILE_UPGRADE_HOST_TOKEN_UNAVAILABLE") from exc
    if not isinstance(token, str) or not token or len(token) > 256:
        raise RuntimeError("PROFILE_UPGRADE_HOST_TOKEN_UNAVAILABLE")
    return token


def _offline_prepare_upgrade(profile_root: Path) -> dict[str, Any]:
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
    from aq_next.paper_bootstrap import require_issued_bootstrap_application

    lease = None
    application = None
    schedule = None
    result: dict[str, Any] | None = None
    cleanup_error: BaseException | None = None
    try:
        deadline = time.monotonic() + 30.0
        while True:
            try:
                lease = ProfileLease.acquire(profile_root)
                break
            except ProfileLeaseError as exc:
                if exc.code != "PROFILE_IN_USE" or time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)
        from aq_next.runtime_paths import profile_dir
        if (os.name == "nt" and (os.environ.get("AQN_QA_PACKAGE") == "1" or getattr(sys, "_aqn_qa_package", False) is True) and profile_root == profile_dir().absolute() and not os.path.lexists(profile_root / "paper-profile.json")):
            from aq_next.persistence.preassembly_upgrade import capture_qa_inplace_upgrade
            result = capture_qa_inplace_upgrade(lease)
        elif (os.name == "nt" and profile_root == profile_dir().absolute()
                and not os.path.lexists(profile_root / "paper-profile.json")
                and (os.path.lexists(profile_root / "paper.sqlite3")
                     or os.path.lexists(profile_root / "local-sandbox-paper")
                     or os.path.lexists(profile_root / "personal-weixin"))):
            from aq_next.persistence.preassembly_upgrade import capture_preassembly_upgrade

            if os.path.lexists(profile_root / "paper-account-assembly.json") and os.path.lexists(profile_root / "paper.sqlite3"):
                from aq_next.persistence.legacy_assembled_upgrade import capture_legacy_assembled_upgrade

                result = capture_legacy_assembled_upgrade(lease)
            else:
                result = capture_preassembly_upgrade(
                    lease, sandbox=not os.path.lexists(profile_root / "paper.sqlite3"),
                )
        else:
            application = require_issued_bootstrap_application(_default_application_factory(lease))
            from aq_next.profile_backup_http import ProfileBackupHttpService
            from aq_next.persistence.profile_backup_schedule import ProfileBackupSchedule

            service = ProfileBackupHttpService(
                application, target_launcher=_launch_restored_profile_target,
            )
            schedule = ProfileBackupSchedule(service)
            result = schedule.prepare_upgrade()
    except Exception as exc:
        result = {"status": "failed", "can_continue": False, "error_code": _upgrade_error_code(exc)}
        if result["error_code"] == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED":
            from aq_next.persistence.preassembly_upgrade import PreassemblyUpgradeDetail, PreassemblyUpgradeError

            if isinstance(exc, PreassemblyUpgradeError) and isinstance(exc.detail, PreassemblyUpgradeDetail):
                result["prepare_detail"] = exc.detail.value
    finally:
        if schedule is not None:
            try:
                schedule.close()
            except BaseException as exc:
                cleanup_error = exc
        if application is not None:
            try:
                application.close()
            except BaseException as exc:
                cleanup_error = cleanup_error or exc
        if lease is not None:
            try:
                lease.close()
            except BaseException as exc:
                cleanup_error = cleanup_error or exc
    if cleanup_error is not None:
        return {
            "status": "failed", "can_continue": False,
            "error_code": _upgrade_error_code(cleanup_error, "PROFILE_UPGRADE_OWNER_CLOSE_FAILED"),
        }
    return result or {"status": "failed", "can_continue": False, "error_code": "PROFILE_UPGRADE_BACKUP_RESPONSE_INVALID"}


def _prepare_existing_profiles(explicit_roots: list[Path]) -> dict[str, Any]:
    from aq_next.paper_background_host import (
        BackgroundHostRegistry, loopback_open, profile_digest, request_safe_host_exit,
    )

    profiles = _upgrade_profiles(explicit_roots)
    if not profiles:
        return {
            "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1",
            "status": "NO_EXISTING_PROFILES", "can_continue": True,
            "profiles": [],
        }

    active_hosts: list[tuple[Path, Any, str]] = []
    for profile in profiles:
        registry = BackgroundHostRegistry(profile)
        host = registry.lookup(opener=loopback_open)
        if host is not None:
            try:
                token = _active_host_token(host.url, loopback_open)
            except Exception as exc:
                return {
                    "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
                    "can_continue": False, "error_code": _upgrade_error_code(exc),
                    "profiles": [],
                }
            active_hosts.append((profile, host, token))

    # Use the existing host-exit owner before acquiring a profile lease for
    # the offline backup helper. The installer is an explicit upgrade action;
    # each active process still enforces its normal STOP/close preconditions.
    for profile, host, token in active_hosts:
        result = request_safe_host_exit(
            host.url, token, opener=loopback_open, timeout_seconds=30.0,
        )
        if result.get("state") not in {"HTTP_DRAINING", "CLOSED"}:
            code = result.get("reason_code") or result.get("state")
            if not isinstance(code, str) or not re.fullmatch(r"[A-Z0-9_]{1,96}", code):
                code = "PAPER_HOST_EXIT_NOT_CLOSED"
            return {
                "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
                "can_continue": False, "error_code": code,
                "profiles": [],
            }
        registry = BackgroundHostRegistry(profile)
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            current = registry.lookup(opener=loopback_open)
            if (current is None or current.process_id != host.process_id) and _background_process_has_exited(
                host.process_id,
            ):
                break
            time.sleep(0.25)
        else:
            return {
                "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
                "can_continue": False, "error_code": "PROFILE_UPGRADE_HOST_SHUTDOWN_TIMEOUT",
                "profiles": [],
            }

    prepared: list[dict[str, Any]] = []
    for profile in profiles:
        try:
            if not tuple(profile.iterdir()):
                continue
        except OSError:
            return {
                "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
                "can_continue": False, "error_code": "PROFILE_UPGRADE_PROFILE_READ_FAILED",
                "profiles": prepared,
            }
        backup = _offline_prepare_upgrade(profile)
        bundle_ref = backup.get("bundle_ref") if type(backup) is dict else None
        if (
            type(backup) is not dict
            or backup.get("status") != "succeeded"
            or backup.get("can_continue") is not True
            or backup.get("capture_succeeded") is not True
            or not isinstance(bundle_ref, str)
            or _UPGRADE_BUNDLE_REF.fullmatch(bundle_ref) is None
        ):
            error_code = backup.get("error_code") if type(backup) is dict else None
            if not isinstance(error_code, str) or not re.fullmatch(r"[A-Z0-9_]{1,96}", error_code):
                error_code = "PROFILE_UPGRADE_BACKUP_NOT_READY"
            failure = {
                "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
                "can_continue": False, "error_code": error_code,
                "profiles": prepared,
            }
            if error_code == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED" and "prepare_detail" in backup:
                failure["prepare_detail"] = backup["prepare_detail"]
            return failure
        entry = {
            "profile_id": profile_digest(profile),
            "bundle_ref": bundle_ref,
            "backup_status": "succeeded",
        }
        if "degraded_prepare_reason" in backup:
            entry["degraded_prepare_reason"] = backup["degraded_prepare_reason"]
        prepared.append(entry)

    return {
        "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1",
        "status": "SUCCEEDED", "can_continue": True,
        "profiles": prepared,
    }


def _write_upgrade_result(path: Path, result: dict[str, Any]) -> None:
    import sys

    if not getattr(sys, "frozen", False):
        raise RuntimeError("FROZEN_UPGRADE_HELPER_REQUIRED")
    executable_root = Path(sys.executable).resolve(strict=True).parent
    requested = Path(path).expanduser().absolute()
    parent = requested.parent.resolve(strict=True)
    if (
        parent != executable_root
        or not re.fullmatch(r"\.aqn-upgrade-[0-9a-f]{32}\.json", requested.name)
    ):
        raise RuntimeError("PROFILE_UPGRADE_RESULT_PATH_REJECTED")
    payload = json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    descriptor = os.open(
        requested, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        0o600,
    )
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(payload)
        stream.flush()


def _internal_prepare_upgrade(arguments: list[str]) -> int:
    import argparse

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--result-file", type=Path, required=True)
    parser.add_argument("--profile-root", type=Path, action="append", default=[])
    options = parser.parse_args(arguments)
    try:
        result = _prepare_existing_profiles(options.profile_root)
    except Exception as exc:
        result = {
            "schema": "AQN-DESKTOP-UPGRADE-PREPARE/1", "status": "FAILED",
            "can_continue": False, "error_code": _upgrade_error_code(exc),
            "profiles": [],
        }
    from aq_next.native_installer import (
        UPGRADE_RESULT_ACCESS_DENIED, UPGRADE_RESULT_PATH_REJECTED, UPGRADE_RESULT_WRITE_FAILED,
    )

    try:
        _write_upgrade_result(options.result_file, result)
    except PermissionError:
        return UPGRADE_RESULT_ACCESS_DENIED
    except (FileExistsError, FileNotFoundError, NotADirectoryError, RuntimeError, ValueError):
        return UPGRADE_RESULT_PATH_REJECTED
    except OSError:
        return UPGRADE_RESULT_WRITE_FAILED
    return 0


def _internal_record_technical_review(arguments: list[str]) -> int:
    """Record a reviewer report through the installed app's original owners."""
    import argparse
    import sys

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--profile-root", type=Path, required=True)
    parser.add_argument("--review-report", type=Path, required=True)
    parser.add_argument("--evidence-root", type=Path, required=True)
    options = parser.parse_args(arguments)
    result = None
    failure_code = None
    cleanup_code = None
    lease = None
    bootstrap = None
    try:
        if not getattr(sys, "frozen", False):
            raise RuntimeError("INSTALL_IDENTITY_NOT_FROZEN")
        executable = Path(sys.executable).resolve(strict=True)
        from aq_next.native_installer import inspect_installed_candidate_identity

        candidate = inspect_installed_candidate_identity(executable.parent)
        if (type(candidate) is not dict
                or candidate.get("schema") != "AQN-INSTALLED-CANDIDATE-IDENTITY/1"
                or candidate.get("status") != "IDENTITY_VERIFIED_ONLY"):
            raise RuntimeError("INSTALL_IDENTITY_NOT_ESTABLISHED")

        from aq_next.paper_bootstrap import (
            _load_technical_review_package,
            bootstrap_workbench_for,
            create_bootstrap_application,
        )
        from aq_next.persistence.profile_lease import ProfileLease

        report_package = _load_technical_review_package(
            options.review_report, options.evidence_root,
        )
        profile = options.profile_root.expanduser().absolute().resolve(strict=True)
        if not profile.is_dir() or not any(profile.iterdir()):
            raise RuntimeError("PAPER_TECHNICAL_REVIEW_EXISTING_PROFILE_REQUIRED")
        lease = ProfileLease.acquire(profile)
        bootstrap = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(bootstrap)
        opened = bootstrap.open_paper_application(
            command_key="technical-review-maintenance",
            _maintenance_review=True,
        )
        result = workbench._record_technical_review_for_maintenance(
            review_package=report_package,
            open_status=opened,
        )
        result["maintenance_effects"] = {
            "existing_receipt_recovery": "VALIDATED",
            "risk_snapshot_recovery": "NOT_OBSERVED",
            "scheduler_started": False,
            "new_research_order_or_fill_dispatch": False,
            "model_or_market_request": False,
            "trusted_clock_sample": "WINDOWS_NTP",
        }
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
            code = str(exc) if str(exc).isupper() and re.fullmatch(
                r"[A-Z][A-Z0-9_]{0,95}", str(exc),
            ) else type(exc).__name__
        failure_code = code
    finally:
        if bootstrap is not None:
            try:
                bootstrap.close()
            except Exception as exc:
                code = getattr(exc, "code", None)
                cleanup_code = (
                    code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code)
                    else type(exc).__name__
                )
        if lease is not None and cleanup_code is None:
            try:
                lease.close()
            except Exception as exc:
                code = getattr(exc, "code", None)
                cleanup_code = (
                    code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code)
                    else type(exc).__name__
                )

    if cleanup_code is not None:
        if result is not None:
            result = {
                "schema": "AQN-PAPER-ENGINEERING-REVIEW-MAINTENANCE-RECEIPT/1",
                "status": "RECORDED_CLOSE_FAILED",
                "record_key": result.get("record_key"),
                "technical_acceptance_sha256": result.get("technical_acceptance_sha256"),
                "cleanup_error_code": cleanup_code,
                "scheduler_started": False,
                "execution_authority": False,
            }
        else:
            failure_code = cleanup_code
    if result is None:
        result = {
            "schema": "AQN-PAPER-ENGINEERING-REVIEW-MAINTENANCE-RECEIPT/1",
            "status": "FAILED",
            "error_code": failure_code or "PAPER_TECHNICAL_REVIEW_FAILED",
            "records_written": False,
            "execution_authority": False,
        }
    print(json.dumps(result, ensure_ascii=True, sort_keys=True, separators=(",", ":")))
    return 0 if result.get("status") == "RECORDED" else 1


def run_desktop(
    *,
    webview_module: Any | None = None,
    handler: type[Any] | None = None,
    server_factory: Callable[..., ThreadingHTTPServer] = DrainingHTTPServer,
    opener: Callable[..., Any] = urlopen,
    sleeper: Callable[[float], None] = time.sleep,
    profile_root: str | Path | None = None,
    profile_lease: Any | None = None,
    close_after_drain: Callable[[], None] | None = None,
    application_factory: Callable[[Any], Any] | None = None,
    personal_local_services_root: str | Path | None = None,
) -> None:
    """Run one desktop window while owning one explicitly bound profile lease.

    ``profile_lease`` is a trusted-host capability transfer.  When supplied,
    this function does not acquire a second lock.  ``close_after_drain`` runs
    only after the backend drained (or before any backend was accepted), and
    before the lease is released.
    """
    from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
    from aq_next.runtime_paths import profile_dir

    if profile_lease is not None and type(profile_lease) is not ProfileLease:
        raise ProfileLeaseError("PROFILE_LEASE_INVALID", "trusted host must supply an exact ProfileLease")
    if close_after_drain is not None and profile_lease is None:
        raise ProfileLeaseError("PROFILE_LEASE_INVALID", "drain callback requires a transferred profile lease")
    if application_factory is not None and handler is not None:
        raise RuntimeError("APPLICATION_FACTORY_HANDLER_CONFLICT")
    if application_factory is not None and profile_lease is None:
        raise ProfileLeaseError("PROFILE_LEASE_INVALID", "application factory requires a transferred profile lease")
    if personal_local_services_root is not None and (
        handler is not None or application_factory is not None or profile_lease is not None
        or close_after_drain is not None or webview_module is not None
        or server_factory is not DrainingHTTPServer
    ):
        raise ProfileLeaseError(
            "PERSONAL_LOCAL_SERVICES_BACKGROUND_HOST_REQUIRED",
            "personal local services require the normal background host lifecycle",
        )
    if (
        handler is None
        and application_factory is None
        and profile_lease is None
        and close_after_drain is None
        and webview_module is None
        and server_factory is DrainingHTTPServer
    ):
        return _run_background_desktop(
            profile_root=profile_root,
            opener=opener,
            sleeper=sleeper,
            personal_local_services_root=personal_local_services_root,
        )
    # Check the default Windows Runtime/loader before acquiring a lease or
    # accepting backend requests in the explicit-handler path as well.
    host = webview_module if webview_module is not None else _load_webview()
    lease = profile_lease
    transferred_lease = lease is not None
    bootstrap_factory = None
    if lease is not None:
        lease.assert_owner()
        if profile_root is not None and Path(profile_root).expanduser().absolute() != lease.profile_root:
            raise ProfileLeaseError("PROFILE_LEASE_MISMATCH", "profile root does not match transferred lease")
    if handler is None and application_factory is None:
        if lease is None:
            root = Path(profile_root) if profile_root is not None else profile_dir()
            lease = ProfileLease.acquire(root)
        bootstrap_factory = _default_application_factory
    backend = None
    application = None
    try:
        if bootstrap_factory is not None:
            created_bootstrap = bootstrap_factory(lease)
            from aq_next.paper_bootstrap import require_issued_bootstrap_application
            application = require_issued_bootstrap_application(created_bootstrap)
            from aq_next.web import handler_for_bootstrap
            handler = handler_for_bootstrap(
                application, target_launcher=_launch_restored_profile_target,
            )
        if application_factory is not None:
            created_application = application_factory(lease)
            from aq_next.paper_application import PaperApplication
            if type(created_application) is not PaperApplication:
                raise RuntimeError("TRUSTED_PAPER_APPLICATION_REQUIRED")
            application = created_application
            if handler is None:
                from aq_next.web import handler_for_profile
                handler = handler_for_profile(lease.profile_root, application=application, profile_lease=lease)
        if handler is None:
            raise RuntimeError("PROFILE_BOUND_HANDLER_REQUIRED")
        if profile_root is not None and lease is None:
            lease = ProfileLease.acquire(profile_root)
        backend = start_backend(handler=handler, server_factory=server_factory)
        wait_until_ready(backend.url, opener=opener, sleeper=sleeper)
        # Use pywebview's native save dialog for the existing report/CSV links.
        # Its default cancels downloads even when the browser creates a Blob.
        _configure_host_downloads(host)
        # Window icon: the installed pywebview version exposes no "icon"
        # parameter on create_window (and webview.start(icon=...) is
        # documented GTK/QT-only), so the native window keeps the backend
        # default here. The packaged EXE carries the brand icon through
        # PyInstaller --icon on the frozen aq_next/static/brand/quantvista.ico
        # (declared in packaging/release-sources.json) in build_windows.ps1.
        window_root = profile_root or (lease.profile_root if lease is not None else profile_dir())
        window = _create_host_window(
            host, profile_root=window_root, title=WINDOW_TITLE, url=backend.url,
        )
        # The finally block is a second, idempotent safety boundary for GUI failures.
        window.events.closed += lambda *_args: backend.close()
        host.start()
    finally:
        cleanup_error = None
        if backend is not None:
            try:
                backend.close()
            except BaseException as exc:
                cleanup_error = exc
        if cleanup_error is None and lease is not None and (backend is None or backend._drained):
            if application is not None:
                try:
                    application.close()
                except BaseException as exc:
                    cleanup_error = exc
            if cleanup_error is None and close_after_drain is not None:
                close_after_drain()
            if cleanup_error is None:
                lease.close()
        if cleanup_error is not None:
            if not transferred_lease:
                raise DesktopLifecycleError(
                    cleanup_error, lease=lease, backend=backend, application=application
                ) from cleanup_error
            raise cleanup_error


def _show_profile_in_use_notice() -> None:
    """Explain an already-open account instead of surfacing a traceback dialog."""
    message = (
        "此模拟账户的后台仍被另一个 QuantVista 进程占用，暂时无法连接。"
        "请查看已打开的 QuantVista 窗口，或从可用的托盘图标重开；若后台正在启动，请稍后再打开。"
        "需要退出时，请使用原窗口 Paper 菜单或托盘菜单中的安全退出。"
    )
    if os.name == "nt":
        try:
            import ctypes

            ctypes.windll.user32.MessageBoxW(None, message, "QuantVista", 0x30)
            return
        except (AttributeError, OSError):
            pass
    import sys

    print(message, file=sys.stderr)


def _desktop_startup_error_message(error: BaseException) -> str:
    """Return actionable startup guidance without exposing exception contents."""
    from aq_next.windows_webview2 import NativeWebView2Error

    native_guidance = {
        "WEBVIEW2_LOADER_MISSING": "安装文件中的 WebView2Loader.dll 缺失。请使用完整 QuantVista 安装包修复安装后重试。",
        "WEBVIEW2_LOADER_LOAD_FAILED": "Windows 无法加载安装包中的 WebView2Loader.dll。请使用与本机架构匹配的完整安装包修复，并检查 Windows 安全中心中的阻止记录。",
        "WEBVIEW2_RUNTIME_UNAVAILABLE": "Microsoft Edge WebView2 Runtime 不可用。请在 Windows 已安装的应用中修复它；若尚未安装，请从 Microsoft 官方 WebView2 下载页面安装 Evergreen Runtime 后重试。",
        "WEBVIEW2_ENVIRONMENT_OVERRIDE": "启动环境包含 WebView2 自定义覆盖项。请从常规 QuantVista 快捷方式启动；若仍失败，请检查 WEBVIEW2_BROWSER_EXECUTABLE_FOLDER、WEBVIEW2_USER_DATA_FOLDER 和 WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS，恢复应用默认启动配置。",
        "WEBVIEW2_ENVIRONMENT_FAILED": "WebView2 浏览器进程未能启动。请先从托盘安全退出同账户的 QuantVista，再重试；检查账户目录的写入权限和 Windows 安全中心的阻止记录，必要时修复 WebView2 Runtime。",
        "WEBVIEW2_CONTROLLER_FAILED": "WebView2 无法创建桌面页面。请在本机交互桌面重试，并修复 Microsoft Edge WebView2 Runtime。",
        "WEBVIEW2_NAVIGATION_FAILED": "桌面页面无法连接本机账户后台。请稍后重新打开 QuantVista，并检查系统是否阻止了应用访问本机回环地址。",
        "WEBVIEW2_RENDERER_FAILED": "WebView2 页面进程意外停止。请重新打开 QuantVista；若再次发生，请修复 Microsoft Edge WebView2 Runtime，并检查系统资源与安全中心记录。",
        "WEBVIEW2_STARTUP_TIMEOUT": "WebView2 在 30 秒内未完成主页加载。请稍后重新打开 QuantVista；若再次发生，请检查 WebView2 Runtime、系统资源及本机回环访问。",
        "WEBVIEW2_STARTUP_TIMER_FAILED": "Windows 无法创建桌面启动超时保护。请关闭不需要的程序以释放系统资源，再重新打开 QuantVista。",
        "WEBVIEW2_PROFILE_UNWRITABLE": "WebView2 无法创建页面缓存目录。请检查此账户目录的写入权限及磁盘空间，再重新打开 QuantVista；请保留原账户文件。",
    }
    native_error = None
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, NativeWebView2Error):
            native_error = current
            break
        current = current.__cause__
    if isinstance(error, DesktopLifecycleError):
        guidance = (
            "桌面启动清理尚未完成。请保留账户目录和备份；先从托盘重开原账户，"
            "或重新打开 QuantVista 连接原后台，再使用安全退出后重试。"
        )
    elif getattr(error, "code", None) in {
        "PERSONAL_LOCAL_SERVICES_ROOT_OR_ARTIFACTS_INVALID",
        "PERSONAL_LOCAL_SERVICE_PLATFORM_UNSUPPORTED",
        "PERSONAL_LOCAL_SERVICES_BACKGROUND_HOST_REQUIRED",
    }:
        guidance = "个人本机服务目录或所需文件不可用。请使用本机项目的 build 目录，并保留原账户目录。"
    elif getattr(error, "code", None) == "PERSONAL_LOCAL_SERVICES_NOT_RUNNING_FOR_ATTACHED_HOST":
        guidance = "已有 QuantVista 后台未连接所需的本机服务。请从已配置本机服务的入口打开后台。"
    elif getattr(error, "code", None) == "PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH":
        guidance = "本机服务端口响应与预期服务不符。为保护已有进程，QuantVista 未替换或关闭该服务。"
    elif getattr(error, "code", None) in {
        "PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE",
        "PERSONAL_LOCAL_SERVICE_START_FAILED",
        "PERSONAL_LOCAL_SERVICE_EXITED_DURING_START",
        "PERSONAL_LOCAL_SERVICE_STARTUP_TIMEOUT",
        "PERSONAL_LOCAL_SERVICE_HTTP_UNAVAILABLE",
        "PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED",
        "PERSONAL_LOCAL_SERVICE_LOG_UNAVAILABLE",
    }:
        guidance = "个人本机服务未能安全启动或退出。请检查项目 tools/personal-local-services 日志后重试。"
    elif native_error is not None and native_error.code in native_guidance:
        guidance = native_guidance[native_error.code]
    else:
        detail = str(error).casefold()
        if "webview2" in detail:
            guidance = (
                "Windows 桌面运行组件不可用。请修复 QuantVista 安装，并确认 Microsoft Edge "
                "WebView2 Runtime 可用后重试。"
            )
        elif "desktop host dependency is missing" in detail:
            guidance = "Windows 桌面宿主组件缺失。请修复 QuantVista 安装后重试。"
        elif "backend did not become ready" in detail:
            guidance = "账户后台服务未能在启动期限内就绪。请稍后重试并检查系统资源。"
        else:
            guidance = "QuantVista 无法打开桌面。请保留账户目录和备份，稍后重试。"
    code = getattr(native_error if native_error is not None else error, "code", None)
    if type(code) is not str or not re.fullmatch(r"[A-Z0-9_]{1,96}", code):
        code = type(error).__name__
    native_status = ""
    if native_error is not None and type(native_error.hresult) is int:
        native_status = f" / HRESULT 0x{native_error.hresult:08X}"
    return f"{guidance}\n\n诊断标识：{code}{native_status}"


def _show_desktop_startup_error(error: BaseException) -> None:
    message = _desktop_startup_error_message(error)
    if os.name == "nt":
        try:
            import ctypes

            ctypes.windll.user32.MessageBoxW(None, message, WINDOW_TITLE, 0x10)
            return
        except Exception:
            pass
    import sys

    stream = getattr(sys, "stderr", None)
    if stream is not None:
        print(message, file=stream)


def main(argv=None) -> None:
    import argparse

    if sys.stderr is None:
        os.environ["TQDM_DISABLE"] = "1"

    from aq_next.persistence.profile_lease import ProfileLeaseError

    arguments = sys.argv[1:] if argv is None else list(argv)
    if arguments and arguments[0] in {
        "--sandbox-transfer-export", "--sandbox-transfer-import", "--sandbox-transfer-reacquire",
    }:
        from aq_next.persistence.sandbox_profile_transfer import (
            SandboxTransferError, cli_main as sandbox_transfer_main,
        )

        try:
            raise SystemExit(sandbox_transfer_main(arguments))
        except SandboxTransferError as exc:
            print(json.dumps({"status": "REFUSED", "code": exc.code}, ensure_ascii=False), file=sys.stderr)
            raise SystemExit(1) from None
        except Exception:
            print(json.dumps({"status": "REFUSED", "code": "SANDBOX_TRANSFER_IO_FAILED"}, ensure_ascii=False), file=sys.stderr)
            raise SystemExit(1) from None
    if arguments and arguments[0] == "--aqn-internal-native-install":
        from aq_next.native_installer import internal_main

        raise SystemExit(internal_main(arguments[1:]))
    if arguments and arguments[0] == "--aqn-restore-preassembly-upgrade":
        from aq_next.persistence.preassembly_upgrade import REFERENCE, restore_preassembly_upgrade
        from aq_next.runtime_paths import user_data_dir

        if len(arguments) != 2 or not REFERENCE.fullmatch(arguments[1]):
            raise SystemExit(2)
        try:
            from aq_next.persistence.legacy_assembled_upgrade import is_legacy_assembled_upgrade, restore_legacy_assembled_upgrade

            bundle = user_data_dir() / "preassembly-upgrade-backups" / arguments[1]
            if is_legacy_assembled_upgrade(bundle):
                restore_legacy_assembled_upgrade(bundle)
            else:
                restore_preassembly_upgrade(bundle)
        except Exception as exc:
            import logging
            logging.getLogger(__name__).error("Preassembly restore refused: %s", _upgrade_error_code(exc))
            raise SystemExit(1) from None
        raise SystemExit(0)
    if arguments and arguments[0] == "--aqn-internal-prepare-upgrade":
        raise SystemExit(_internal_prepare_upgrade(arguments[1:]))
    if arguments and arguments[0] == "--aqn-internal-record-technical-review":
        raise SystemExit(_internal_record_technical_review(arguments[1:]))
    if arguments and arguments[0] == "--aqn-internal-sina-minute-worker":
        from aq_next.data.sina_minute_worker import worker_main

        raise SystemExit(worker_main(arguments[1:]))
    if arguments and arguments[0] == "--aqn-internal-eastmoney-catalog-worker":
        from aq_next.data.eastmoney_catalog import worker_main

        raise SystemExit(worker_main(arguments[1:]))
    if arguments and arguments[0] == "--aqn-internal-official-ashare-directory-worker":
        from aq_next.data.official_ashare_directory import worker_main

        raise SystemExit(worker_main(arguments[1:]))
    if arguments and arguments[0] == "--aqn-internal-trading-calendar-worker":
        from aq_next.data.trading_calendar import worker_main

        raise SystemExit(worker_main(arguments[1:]))
    parser = argparse.ArgumentParser(description="QuantVista desktop")
    parser.add_argument("--validation-session", type=Path, metavar="PARENT_DIRECTORY",
                        help="Create a new isolated SYNTHETIC / TEST_SERVER engineering session")
    parser.add_argument("--profile-root", type=Path, metavar="PROFILE_DIRECTORY",
                        help="Open the specified local Paper profile")
    parser.add_argument(
        "--personal-local-services-root", type=Path, metavar="PROJECT_BUILD_DIRECTORY",
        help="Reuse or start the supported project-local Qwen and AKTools services",
    )
    args = parser.parse_args(arguments)
    if args.validation_session is not None and (
        args.profile_root is not None or args.personal_local_services_root is not None
    ):
        parser.error(
            "--validation-session cannot be combined with --profile-root or "
            "--personal-local-services-root"
        )
    if args.validation_session is None:
        try:
            with _qa_desktop_startup_diagnostics():
                run_desktop(
                    profile_root=args.profile_root,
                    personal_local_services_root=args.personal_local_services_root,
                )
        except ProfileLeaseError as exc:
            if exc.code != "PROFILE_IN_USE":
                if getattr(sys, "frozen", False):
                    _show_desktop_startup_error(exc)
                    raise SystemExit(1) from exc
                raise
            _show_profile_in_use_notice()
            raise SystemExit(2) from exc
        except Exception as exc:
            if not getattr(sys, "frozen", False):
                raise
            _show_desktop_startup_error(exc)
            raise SystemExit(1) from exc
        return
    from aq_next.validation_session import create_validation_session
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench

    session = create_validation_session(args.validation_session)
    try:
        bench = Workbench(session.profile_dir, validation_session=session)
        handler = handler_for_workbench(bench)
    except BaseException:
        session.close()
        raise
    run_desktop(
        handler=handler,
        profile_root=session.profile_dir,
        profile_lease=session.profile_lease,
        close_after_drain=session.close,
    )


if __name__ == "__main__":
    # PyInstaller's multiprocessing hook must route financial-data workers
    # before parsing UI arguments or acquiring any account/profile lease.
    import multiprocessing

    multiprocessing.freeze_support()
    # A frozen entrypoint (and python -m) executes this file as __main__.
    # Backend identity checks import aq_next.desktop; construct the host from
    # that same canonical module instead of a second set of __main__ classes.
    from aq_next.desktop import main as canonical_main

    canonical_main()
