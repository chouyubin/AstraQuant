"""Small Win32 WebView2 host for the existing loopback Paper application.

This module uses the official WebView2Loader.dll C ABI and Win32/COM
interfaces directly. It deliberately does not import pywebview, Python.NET,
WinForms, Qt, or a browser automation package.
"""

from __future__ import annotations

import ctypes
import importlib.util
import os
from pathlib import Path
import platform
import re
import sys
import threading
from typing import Any, Callable
from urllib.parse import urlsplit


__aq_next_backend__ = "win32-webview2"
settings: dict[str, Any] = {}

S_OK = 0
E_FAIL = -2147467259
E_NOINTERFACE = -2147467262
COINIT_APARTMENTTHREADED = 0x2
WM_DESTROY = 0x0002
WM_SIZE = 0x0005
WM_CLOSE = 0x0010
WM_COMMAND = 0x0111
WM_CONTEXTMENU = 0x007B
WM_NULL = 0x0000
WM_LBUTTONUP = 0x0202
WM_LBUTTONDBLCLK = 0x0203
WM_RBUTTONUP = 0x0205
WM_GETMINMAXINFO = 0x0024
WM_TIMER = 0x0113
WM_APP_FATAL = 0x8001
WM_APP_TRAY = 0x8002
WM_APP_SHOW = 0x8003
WM_APP_TRAY_NOTICE = 0x8004
WS_OVERLAPPEDWINDOW = 0x00CF0000
CW_USEDEFAULT = ctypes.c_int(0x80000000).value
SW_HIDE = 0
SW_SHOW = 5
SW_RESTORE = 9
TIMER_STARTUP = 1
STARTUP_TIMEOUT_MS = 30000
TRAY_ICON_ID = 1
TRAY_OPEN_COMMAND = 50001
TRAY_EXIT_COMMAND = 50002
NIM_ADD = 0x00000000
NIM_DELETE = 0x00000002
NIM_SETVERSION = 0x00000004
NIF_MESSAGE = 0x00000001
NIF_ICON = 0x00000002
NIF_TIP = 0x00000004
NOTIFYICON_VERSION_4 = 4
NIN_SELECT = 0x0400
NIN_KEYSELECT = 0x0401
TPM_RIGHTBUTTON = 0x0002
TPM_RETURNCMD = 0x0100
MF_SEPARATOR = 0x0800
IMAGE_ICON = 1
LR_DEFAULTSIZE = 0x0040
LR_SHARED = 0x8000

_HRESULT = ctypes.c_long
_EVENT_REGISTRATION_TOKEN = ctypes.c_longlong
_WINFUNCTYPE = getattr(ctypes, "WINFUNCTYPE", ctypes.CFUNCTYPE)

# Slot numbers and signatures below follow the Microsoft WebView2 SDK
# WebView2.idl / WebView2.h vtable declaration order.
_ENV_CREATE_CONTROLLER = 3
_ENV_CREATE_WEB_RESOURCE_RESPONSE = 4
_CONTROLLER_PUT_IS_VISIBLE = 4
_CONTROLLER_PUT_BOUNDS = 6
_CONTROLLER_CLOSE = 24
_CONTROLLER_GET_CORE_WEBVIEW2 = 25
_CORE_NAVIGATION_STARTING_ADD = 7
_CORE_NAVIGATION_STARTING_REMOVE = 8
_CORE_NAVIGATION_COMPLETED_ADD = 15
_CORE_NAVIGATION_COMPLETED_REMOVE = 16
_CORE_PROCESS_FAILED_ADD = 25
_CORE_PROCESS_FAILED_REMOVE = 26
_CORE_NEW_WINDOW_REQUESTED_ADD = 44
_CORE_NEW_WINDOW_REQUESTED_REMOVE = 45
_CORE_WEB_RESOURCE_REQUESTED_ADD = 55
_CORE_WEB_RESOURCE_REQUESTED_REMOVE = 56
_CORE_ADD_WEB_RESOURCE_REQUESTED_FILTER = 57
_CORE_NAVIGATE = 5
_NAVIGATION_STARTING_GET_URI = 3
_NAVIGATION_STARTING_PUT_CANCEL = 8
_NAVIGATION_COMPLETED_GET_SUCCESS = 3
_NAVIGATION_COMPLETED_GET_WEB_ERROR_STATUS = 4
_NEW_WINDOW_REQUESTED_PUT_HANDLED = 6
_WEB_RESOURCE_REQUESTED_GET_REQUEST = 3
_WEB_RESOURCE_REQUESTED_PUT_RESPONSE = 5
_WEB_RESOURCE_REQUEST_GET_URI = 3

_loader: Any | None = None
_loader_path: Path | None = None
_runtime_version: str | None = None
_window_class_registered = False
_window_class_lock = threading.Lock()
_windows: dict[int, "NativeWindow"] = {}


class NativeWebView2Error(RuntimeError):
    """The installed Runtime or native WebView2 window failed closed."""

    def __init__(
        self, message: str, *, code: str = "WEBVIEW2_HOST_FAILED", hresult: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        # Native numeric status is safe to display; exception messages may
        # contain paths, environment values or provider configuration.
        self.hresult = hresult & 0xffffffff if type(hresult) is int else None


class Menu:
    def __init__(self, title: str, items: list[Any]) -> None:
        self.title = title
        self.items = items


class MenuAction:
    def __init__(self, title: str, function: Callable[[], Any]) -> None:
        self.title = title
        self.function = function


class EventHook:
    def __init__(self) -> None:
        self._callbacks: list[Callable[..., Any]] = []

    def __iadd__(self, callback: Callable[..., Any]):
        if callable(callback):
            self._callbacks.append(callback)
        return self

    def fire(self, *args: Any) -> list[Any]:
        results = []
        for callback in tuple(self._callbacks):
            results.append(callback(*args))
        return results


class WindowEvents:
    def __init__(self) -> None:
        self.closing = EventHook()
        self.closed = EventHook()


def _check_windows() -> None:
    if os.name != "nt":
        raise NativeWebView2Error("The native WebView2 host is available only on Windows")


def is_loopback_url(url: str, *, expected_port: int | None = None) -> bool:
    """Accept only plain HTTP URLs on the exact IPv4 loopback origin."""
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except (TypeError, ValueError):
        return False
    return bool(
        parsed.scheme.lower() == "http"
        and parsed.hostname == "127.0.0.1"
        and port is not None
        and 1 <= port <= 65535
        and (expected_port is None or port == expected_port)
        and parsed.username is None
        and parsed.password is None
    )


def should_block_web_resource(url: str, *, expected_port: int) -> bool:
    """Block external origins while allowing all same-origin Paper routes."""
    try:
        parsed = urlsplit(url)
    except (TypeError, ValueError):
        return True
    scheme = parsed.scheme.lower()
    if scheme == "data":
        return False
    if scheme == "about" and parsed.path.lower() in {"blank", "srcdoc"}:
        return False
    if scheme == "blob":
        return not is_loopback_url(url[5:], expected_port=expected_port)
    return not is_loopback_url(url, expected_port=expected_port)


def _architecture_folder() -> str:
    machine = platform.machine().lower()
    if machine in {"arm64", "aarch64"}:
        return "win-arm64"
    if ctypes.sizeof(ctypes.c_void_p) == 4:
        return "win32"
    return "win-x64"


def _candidate_loader_paths() -> list[Path]:
    folder = _architecture_folder()
    relative = Path("lib") / "runtimes" / folder / "native" / "WebView2Loader.dll"
    candidates: list[Path] = []
    bundle_root = getattr(sys, "_MEIPASS", None)
    if bundle_root:
        candidates.append(Path(bundle_root) / "webview" / relative)
    try:
        spec = importlib.util.find_spec("webview")
    except (ImportError, ValueError, AttributeError):
        spec = None
    if spec is not None:
        package_dirs = list(spec.submodule_search_locations or ())
        if spec.origin:
            package_dirs.insert(0, str(Path(spec.origin).parent))
        candidates.extend(Path(root) / relative for root in package_dirs)
    # PyInstaller and standard pip installs both expose the package path above.
    # This final candidate covers the conventional frozen layout without
    # resolving or importing the pywebview package.
    if bundle_root:
        candidates.append(Path(bundle_root) / relative)
    return candidates


def _load_loader() -> tuple[Any, Path]:
    global _loader, _loader_path
    if _loader is not None and _loader_path is not None:
        return _loader, _loader_path
    _check_windows()
    candidates = _candidate_loader_paths()
    path = next((item for item in candidates if item.is_file()), None)
    if path is None:
        raise NativeWebView2Error(
            "The existing architecture-matched WebView2Loader.dll was not found",
            code="WEBVIEW2_LOADER_MISSING",
        )
    try:
        library = ctypes.WinDLL(str(path))
    except OSError as exc:
        raise NativeWebView2Error(
            "WebView2Loader.dll could not be loaded", code="WEBVIEW2_LOADER_LOAD_FAILED",
        ) from exc
    _loader, _loader_path = library, path.resolve()
    return library, _loader_path


def preflight() -> dict[str, str]:
    """Validate the existing loader and Evergreen Runtime before profile use."""
    global _runtime_version
    _check_windows()
    overrides = (
        "WEBVIEW2_BROWSER_EXECUTABLE_FOLDER",
        "WEBVIEW2_USER_DATA_FOLDER",
        "WEBVIEW2_ADDITIONAL_BROWSER_ARGUMENTS",
    )
    present = [name for name in overrides if os.environ.get(name)]
    if present:
        raise NativeWebView2Error(
            "WebView2 process overrides are unsupported: " + ", ".join(present),
            code="WEBVIEW2_ENVIRONMENT_OVERRIDE",
        )
    loader, path = _load_loader()
    get_version = loader.GetAvailableCoreWebView2BrowserVersionString
    get_version.argtypes = [ctypes.c_wchar_p, ctypes.POINTER(ctypes.c_void_p)]
    get_version.restype = _HRESULT
    version_buffer = ctypes.c_void_p()
    result = get_version(None, ctypes.byref(version_buffer))
    if result < 0 or not version_buffer.value:
        raise NativeWebView2Error(
            f"The installed Microsoft Edge WebView2 Runtime is unavailable (HRESULT 0x{result & 0xffffffff:08X})",
            code="WEBVIEW2_RUNTIME_UNAVAILABLE", hresult=result,
        )
    try:
        version = ctypes.wstring_at(version_buffer.value)
    finally:
        ole32 = ctypes.OleDLL("ole32")
        ole32.CoTaskMemFree.argtypes = [ctypes.c_void_p]
        ole32.CoTaskMemFree.restype = None
        ole32.CoTaskMemFree(version_buffer)
    if not version:
        raise NativeWebView2Error(
            "The WebView2 Runtime returned an empty version", code="WEBVIEW2_RUNTIME_UNAVAILABLE",
        )
    _runtime_version = version
    return {"loader": str(path), "runtime_version": version}


class _GUID(ctypes.Structure):
    _fields_ = [
        ("Data1", ctypes.c_uint32),
        ("Data2", ctypes.c_uint16),
        ("Data3", ctypes.c_uint16),
        ("Data4", ctypes.c_ubyte * 8),
    ]

    @classmethod
    def from_text(cls, value: str) -> "_GUID":
        import uuid

        return cls.from_buffer_copy(uuid.UUID(value).bytes_le)


_IID_IUNKNOWN = _GUID.from_text("00000000-0000-0000-C000-000000000046")
_IID_ENVIRONMENT_COMPLETED = _GUID.from_text("4E8A3389-C9D8-4BD2-B6B5-124FEE6CC14D")
_IID_CONTROLLER_COMPLETED = _GUID.from_text("6C4819F3-C9B7-4260-8127-C9F5BDE7F68C")
_IID_NAVIGATION_STARTING = _GUID.from_text("9ADBE429-F36D-432B-9DDC-F8881FBD76E3")
_IID_NAVIGATION_COMPLETED = _GUID.from_text("D33A35BF-1C49-4F98-93AB-006E0533FE1C")
_IID_NEW_WINDOW_REQUESTED = _GUID.from_text("D4C185FE-C81C-4989-97AF-2D3FA7AB5651")
_IID_PROCESS_FAILED = _GUID.from_text("79E0AEA4-990B-42D9-AA1D-0FCC2E5BC7F1")
_IID_WEB_RESOURCE_REQUESTED = _GUID.from_text("AB00B74C-15F1-4646-80E8-E76341D25D71")


class _COMInterface(ctypes.Structure):
    _fields_ = [("lpVtbl", ctypes.POINTER(ctypes.c_void_p)), ("references", ctypes.c_long)]


def _guid_bytes(value: _GUID) -> bytes:
    return ctypes.string_at(ctypes.byref(value), ctypes.sizeof(_GUID))


class _ComHandler:
    """Minimal ref-counted IUnknown event/callback implementation."""

    def __init__(
        self,
        interface_id: _GUID,
        invoke_signature: tuple[Any, ...],
        callback: Callable[..., Any],
        on_error: Callable[[BaseException], None],
    ) -> None:
        winfun = _WINFUNCTYPE
        self.interface_id = _guid_bytes(interface_id)
        self.callback = callback
        self.on_error = on_error
        self._count = 1
        self._lock = threading.Lock()

        @winfun(_HRESULT, ctypes.c_void_p, ctypes.POINTER(_GUID), ctypes.POINTER(ctypes.c_void_p))
        def query_interface(_this, iid, result):
            if not iid or not result:
                return E_FAIL
            if _guid_bytes(iid.contents) not in (self.interface_id, _guid_bytes(_IID_IUNKNOWN)):
                result[0] = None
                return E_NOINTERFACE
            result[0] = ctypes.cast(ctypes.pointer(self.interface), ctypes.c_void_p).value
            add_ref(_this)
            return S_OK

        @winfun(ctypes.c_ulong, ctypes.c_void_p)
        def add_ref(_this):
            with self._lock:
                self._count += 1
                return self._count

        @winfun(ctypes.c_ulong, ctypes.c_void_p)
        def release(_this):
            with self._lock:
                self._count = max(0, self._count - 1)
                return self._count

        invoke_type = winfun(_HRESULT, ctypes.c_void_p, *invoke_signature)

        @invoke_type
        def invoke(_this, *arguments):
            try:
                self.callback(*arguments)
                return S_OK
            except BaseException as exc:  # never unwind Python through a COM ABI
                try:
                    self.on_error(exc)
                except BaseException:
                    pass
                return E_FAIL

        self._callbacks = (query_interface, add_ref, release, invoke)
        self._vtable = (ctypes.c_void_p * 4)(
            *(ctypes.cast(item, ctypes.c_void_p).value for item in self._callbacks)
        )
        self.interface = _COMInterface(self._vtable, 1)

    @property
    def pointer(self) -> ctypes.c_void_p:
        return ctypes.cast(ctypes.pointer(self.interface), ctypes.c_void_p)


def _com_method(pointer: Any, slot: int, result_type: Any, argument_types: tuple[Any, ...], *args: Any):
    raw_pointer = pointer.value if isinstance(pointer, ctypes.c_void_p) else pointer
    if not raw_pointer:
        raise NativeWebView2Error("WebView2 returned a null COM interface")
    table = ctypes.cast(pointer, ctypes.POINTER(ctypes.POINTER(ctypes.c_void_p))).contents
    function = _WINFUNCTYPE(result_type, ctypes.c_void_p, *argument_types)(table[slot])
    return function(pointer, *args)


def _com_pointer(pointer: Any) -> ctypes.c_void_p:
    value = pointer.value if isinstance(pointer, ctypes.c_void_p) else pointer
    if not value:
        raise NativeWebView2Error("WebView2 returned a null COM interface")
    return ctypes.c_void_p(value)


def _retain_com(pointer: Any) -> ctypes.c_void_p:
    """Take an owned COM reference to a borrowed callback interface pointer."""
    owned = _com_pointer(pointer)
    _com_method(owned, 1, ctypes.c_ulong, ())  # IUnknown::AddRef
    return owned


def _release_com(pointer: Any) -> int | None:
    """Release one owned COM reference, accepting pointer wrappers or raw values."""
    value = pointer.value if isinstance(pointer, ctypes.c_void_p) else pointer
    if not value:
        return None
    return int(_com_method(ctypes.c_void_p(value), 2, ctypes.c_ulong, ()))


class _POINT(ctypes.Structure):
    _fields_ = [("x", ctypes.c_long), ("y", ctypes.c_long)]


class _RECT(ctypes.Structure):
    _fields_ = [
        ("left", ctypes.c_long), ("top", ctypes.c_long),
        ("right", ctypes.c_long), ("bottom", ctypes.c_long),
    ]


class _MINMAXINFO(ctypes.Structure):
    _fields_ = [
        ("ptReserved", _POINT), ("ptMaxSize", _POINT), ("ptMaxPosition", _POINT),
        ("ptMinTrackSize", _POINT), ("ptMaxTrackSize", _POINT),
    ]


class _NOTIFYICONDATAW(ctypes.Structure):
    """Shell tray icon structure; fields follow the current Windows SDK ABI."""

    _fields_ = [
        ("cbSize", ctypes.c_uint), ("hWnd", ctypes.c_void_p),
        ("uID", ctypes.c_uint), ("uFlags", ctypes.c_uint),
        ("uCallbackMessage", ctypes.c_uint), ("hIcon", ctypes.c_void_p),
        ("szTip", ctypes.c_wchar * 128), ("dwState", ctypes.c_uint),
        ("dwStateMask", ctypes.c_uint), ("szInfo", ctypes.c_wchar * 256),
        ("uTimeoutOrVersion", ctypes.c_uint), ("szInfoTitle", ctypes.c_wchar * 64),
        ("dwInfoFlags", ctypes.c_uint), ("guidItem", ctypes.c_ubyte * 16),
        ("hBalloonIcon", ctypes.c_void_p),
    ]


class _MSG(ctypes.Structure):
    _fields_ = [
        ("hwnd", ctypes.c_void_p), ("message", ctypes.c_uint),
        ("wParam", ctypes.c_size_t), ("lParam", ctypes.c_ssize_t),
        ("time", ctypes.c_uint), ("pt", _POINT),
    ]


class _WNDCLASSEXW(ctypes.Structure):
    pass


_WNDPROC = _WINFUNCTYPE(
    ctypes.c_ssize_t, ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t
)
_WNDCLASSEXW._fields_ = [
    ("cbSize", ctypes.c_uint), ("style", ctypes.c_uint), ("lpfnWndProc", _WNDPROC),
    ("cbClsExtra", ctypes.c_int), ("cbWndExtra", ctypes.c_int),
    ("hInstance", ctypes.c_void_p), ("hIcon", ctypes.c_void_p),
    ("hCursor", ctypes.c_void_p), ("hbrBackground", ctypes.c_void_p),
    ("lpszMenuName", ctypes.c_wchar_p), ("lpszClassName", ctypes.c_wchar_p),
    ("hIconSm", ctypes.c_void_p),
]


def _win_api() -> tuple[Any, Any, Any]:
    user32 = ctypes.WinDLL("user32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    ole32 = ctypes.OleDLL("ole32")
    user32.DefWindowProcW.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t]
    user32.DefWindowProcW.restype = ctypes.c_ssize_t
    user32.RegisterClassExW.argtypes = [ctypes.POINTER(_WNDCLASSEXW)]
    user32.RegisterClassExW.restype = ctypes.c_ushort
    user32.CreateWindowExW.argtypes = [
        ctypes.c_uint, ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint,
        ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p,
    ]
    user32.CreateWindowExW.restype = ctypes.c_void_p
    user32.GetMessageW.argtypes = [ctypes.POINTER(_MSG), ctypes.c_void_p, ctypes.c_uint, ctypes.c_uint]
    user32.GetMessageW.restype = ctypes.c_int
    user32.TranslateMessage.argtypes = [ctypes.POINTER(_MSG)]
    user32.DispatchMessageW.argtypes = [ctypes.POINTER(_MSG)]
    user32.PostMessageW.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_ssize_t]
    user32.PostMessageW.restype = ctypes.c_int
    user32.ShowWindow.argtypes = [ctypes.c_void_p, ctypes.c_int]
    user32.ShowWindow.restype = ctypes.c_int
    user32.SetWindowTextW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
    user32.SetWindowTextW.restype = ctypes.c_int
    user32.MessageBoxW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_uint]
    user32.MessageBoxW.restype = ctypes.c_int
    user32.DestroyWindow.argtypes = [ctypes.c_void_p]
    user32.DestroyWindow.restype = ctypes.c_int
    user32.GetClientRect.argtypes = [ctypes.c_void_p, ctypes.POINTER(_RECT)]
    user32.GetClientRect.restype = ctypes.c_int
    user32.SetTimer.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_uint, ctypes.c_void_p]
    user32.KillTimer.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    user32.CreateMenu.restype = ctypes.c_void_p
    user32.CreatePopupMenu.restype = ctypes.c_void_p
    user32.AppendMenuW.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_size_t, ctypes.c_wchar_p]
    user32.AppendMenuW.restype = ctypes.c_int
    user32.SetMenu.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    user32.SetMenu.restype = ctypes.c_int
    user32.DrawMenuBar.argtypes = [ctypes.c_void_p]
    user32.SetForegroundWindow.argtypes = [ctypes.c_void_p]
    user32.GetCursorPos.argtypes = [ctypes.POINTER(_POINT)]
    user32.GetCursorPos.restype = ctypes.c_int
    user32.TrackPopupMenu.argtypes = [
        ctypes.c_void_p, ctypes.c_uint, ctypes.c_int, ctypes.c_int,
        ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p,
    ]
    user32.TrackPopupMenu.restype = ctypes.c_uint
    user32.DestroyMenu.argtypes = [ctypes.c_void_p]
    user32.LoadImageW.argtypes = [
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_uint,
        ctypes.c_int, ctypes.c_int, ctypes.c_uint,
    ]
    user32.LoadImageW.restype = ctypes.c_void_p
    user32.RegisterWindowMessageW.argtypes = [ctypes.c_wchar_p]
    user32.RegisterWindowMessageW.restype = ctypes.c_uint
    kernel32.GetModuleHandleW.argtypes = [ctypes.c_wchar_p]
    kernel32.GetModuleHandleW.restype = ctypes.c_void_p
    ole32.CoInitializeEx.argtypes = [ctypes.c_void_p, ctypes.c_uint]
    ole32.CoInitializeEx.restype = _HRESULT
    ole32.CoUninitialize.argtypes = []
    ole32.CoTaskMemFree.argtypes = [ctypes.c_void_p]
    ole32.CoTaskMemFree.restype = None
    return user32, kernel32, ole32


class NativeWindow:
    def __init__(
        self, title: str, url: str, *, width: int, height: int,
        min_size: tuple[int, int], menu: list[Any], user_data_folder: str | Path,
        tray_exit_callback: Callable[[], Any] | None = None,
    ) -> None:
        if not is_loopback_url(url):
            raise NativeWebView2Error("The WebView2 host accepts only an exact 127.0.0.1 HTTP origin")
        if not user_data_folder:
            raise NativeWebView2Error("An explicit WebView2 user-data folder is required")
        self.title = title
        self.url = url
        self.port = urlsplit(url).port
        self.width, self.height = int(width), int(height)
        self.min_size = (int(min_size[0]), int(min_size[1]))
        self.menu = menu
        self.tray_exit_callback = tray_exit_callback
        self.user_data_folder = Path(user_data_folder).expanduser().absolute()
        self.events = WindowEvents()
        self.hwnd: int | None = None
        self.controller: Any = None
        self.core: Any = None
        self.environment: Any = None
        self._api: tuple[Any, Any, Any] | None = None
        self._handlers: list[_ComHandler] = []
        self._event_tokens: list[tuple[Any, int, int]] = []
        self._menu_actions: dict[int, Callable[[], Any]] = {}
        self._shell_api: Any | None = None
        self._tray_data: _NOTIFYICONDATAW | None = None
        self._tray_installed = False
        self._tray_version_4 = False
        self._tray_failure: dict[str, Any] | None = None
        self._tray_notice_shown = False
        self._taskbar_created_message = 0
        self._next_menu_id = 40001
        self._fatal: BaseException | None = None
        self._closed = False
        self._started = False
        self._startup_ready = False
        self._com_cleanup_done = False
        self._com_initialized = False
        self._navigation_state = "CREATED"

    @property
    def tray_available(self) -> bool:
        """Whether the shell actually accepted the current notification icon."""
        return self._tray_installed and self.hwnd is not None and not self._closed

    @property
    def tray_failure(self) -> dict[str, Any] | None:
        # Do not expose mutable host state or exception text containing paths.
        return dict(self._tray_failure) if self._tray_failure is not None else None

    def _fail(self, error: BaseException) -> None:
        if self._fatal is None:
            self._fatal = error
        if self.hwnd:
            self._api[0].PostMessageW(self.hwnd, WM_APP_FATAL, 0, 0)

    def _new_handler(
        self, iid: _GUID, signature: tuple[Any, ...], callback: Callable[..., Any]
    ) -> _ComHandler:
        handler = _ComHandler(iid, signature, callback, self._fail)
        self._handlers.append(handler)
        return handler

    def _register_event(
        self, core: Any, add_slot: int, remove_slot: int,
        iid: _GUID, callback: Callable[..., Any],
    ) -> None:
        handler = self._new_handler(iid, (ctypes.c_void_p, ctypes.c_void_p), callback)
        token = _EVENT_REGISTRATION_TOKEN()
        result = _com_method(
            core, add_slot, _HRESULT,
            (ctypes.c_void_p, ctypes.POINTER(_EVENT_REGISTRATION_TOKEN)),
            handler.pointer, ctypes.byref(token),
        )
        if result < 0:
            raise NativeWebView2Error(f"WebView2 event registration failed (HRESULT 0x{result & 0xffffffff:08X})")
        self._event_tokens.append((core, remove_slot, token.value))

    def _on_environment(self, result: int, environment: Any) -> None:
        if self._com_cleanup_done:
            return
        if result < 0 or not environment:
            self._fail(NativeWebView2Error(
                f"WebView2 Runtime environment creation failed (HRESULT 0x{result & 0xffffffff:08X})",
                code="WEBVIEW2_ENVIRONMENT_FAILED", hresult=result,
            ))
            return
        try:
            self.environment = _retain_com(environment)
        except BaseException as exc:
            self._fail(exc)
            return
        self._navigation_state = "ENVIRONMENT_READY"
        handler = self._new_handler(
            _IID_CONTROLLER_COMPLETED,
            (_HRESULT, ctypes.c_void_p),
            self._on_controller,
        )
        result = _com_method(
            self.environment, _ENV_CREATE_CONTROLLER, _HRESULT, (ctypes.c_void_p, ctypes.c_void_p),
            self.hwnd, handler.pointer,
        )
        if result < 0:
            self._fail(NativeWebView2Error(
                f"WebView2 controller creation failed (HRESULT 0x{result & 0xffffffff:08X})",
                code="WEBVIEW2_CONTROLLER_FAILED", hresult=result,
            ))

    def _on_controller(self, result: int, controller: Any) -> None:
        if self._com_cleanup_done:
            return
        if result < 0 or not controller:
            self._fail(NativeWebView2Error(
                f"WebView2 controller creation failed (HRESULT 0x{result & 0xffffffff:08X})",
                code="WEBVIEW2_CONTROLLER_FAILED", hresult=result,
            ))
            return
        try:
            self.controller = _retain_com(controller)
        except BaseException as exc:
            self._fail(exc)
            return
        core_out = ctypes.c_void_p()
        result = _com_method(
            self.controller, _CONTROLLER_GET_CORE_WEBVIEW2, _HRESULT,
            (ctypes.POINTER(ctypes.c_void_p),), ctypes.byref(core_out),
        )
        if result < 0 or not core_out.value:
            if core_out.value:
                _release_com(core_out)
            self._fail(NativeWebView2Error(
                f"WebView2 CoreWebView2 acquisition failed (HRESULT 0x{result & 0xffffffff:08X})"
            ))
            return
        self.core = core_out
        self._navigation_state = "CONTROLLER_READY"
        try:
            self._register_event(
                self.core, _CORE_NAVIGATION_STARTING_ADD, _CORE_NAVIGATION_STARTING_REMOVE,
                _IID_NAVIGATION_STARTING, self._on_navigation_starting,
            )
            self._register_event(
                self.core, _CORE_NAVIGATION_COMPLETED_ADD, _CORE_NAVIGATION_COMPLETED_REMOVE,
                _IID_NAVIGATION_COMPLETED, self._on_navigation_completed,
            )
            self._register_event(
                self.core, _CORE_NEW_WINDOW_REQUESTED_ADD, _CORE_NEW_WINDOW_REQUESTED_REMOVE,
                _IID_NEW_WINDOW_REQUESTED, self._on_new_window,
            )
            self._register_event(
                self.core, _CORE_PROCESS_FAILED_ADD, _CORE_PROCESS_FAILED_REMOVE,
                _IID_PROCESS_FAILED, self._on_process_failed,
            )
            result = _com_method(
                self.core, _CORE_ADD_WEB_RESOURCE_REQUESTED_FILTER, _HRESULT,
                (ctypes.c_wchar_p, ctypes.c_int), "*", 0,
            )
            if result < 0:
                raise NativeWebView2Error("The WebView2 loopback request filter could not be installed")
            self._register_event(
                self.core, _CORE_WEB_RESOURCE_REQUESTED_ADD, _CORE_WEB_RESOURCE_REQUESTED_REMOVE,
                _IID_WEB_RESOURCE_REQUESTED, self._on_web_resource_requested,
            )
            rect = self._client_bounds()
            result = _com_method(
                self.controller, _CONTROLLER_PUT_BOUNDS, _HRESULT, (_RECT,), rect,
            )
            if result < 0:
                raise NativeWebView2Error("WebView2 controller bounds could not be set")
            result = _com_method(
                self.controller, _CONTROLLER_PUT_IS_VISIBLE, _HRESULT, (ctypes.c_int,), 1,
            )
            if result < 0:
                raise NativeWebView2Error("WebView2 controller could not be made visible")
            result = _com_method(self.core, _CORE_NAVIGATE, _HRESULT, (ctypes.c_wchar_p,), self.url)
            if result < 0:
                raise NativeWebView2Error(
                    f"WebView2 navigation could not start (HRESULT 0x{result & 0xffffffff:08X})",
                    code="WEBVIEW2_NAVIGATION_FAILED", hresult=result,
                )
            self._navigation_state = "NAVIGATE_ACCEPTED_WAITING_FOR_COMPLETION"
        except BaseException as exc:
            self._fail(exc)

    def _on_navigation_starting(self, _sender: Any, args: Any) -> None:
        uri = ctypes.c_void_p()
        result = _com_method(
            args, _NAVIGATION_STARTING_GET_URI, _HRESULT,
            (ctypes.POINTER(ctypes.c_void_p),), ctypes.byref(uri),
        )
        allowed = False
        if result >= 0 and uri.value:
            try:
                requested = ctypes.wstring_at(uri.value)
                allowed = is_loopback_url(requested, expected_port=self.port)
            finally:
                self._api[2].CoTaskMemFree(uri)
        if not allowed:
            if not self._startup_ready:
                self._navigation_state = "INITIAL_NAVIGATION_BLOCKED_BY_ORIGIN_POLICY"
            result = _com_method(
                args, _NAVIGATION_STARTING_PUT_CANCEL, _HRESULT, (ctypes.c_int,), 1,
            )
            if result < 0:
                raise NativeWebView2Error("An external WebView2 navigation could not be cancelled")

    def _read_core_source(self) -> str:
        source = ctypes.c_void_p()
        result = _com_method(
            self.core, 4, _HRESULT, (ctypes.POINTER(ctypes.c_void_p),), ctypes.byref(source),
        )
        if result < 0 or not source.value:
            if source.value:
                self._api[2].CoTaskMemFree(source)
            raise NativeWebView2Error(
                f"WebView2 current source could not be read (HRESULT 0x{result & 0xffffffff:08X})"
            )
        try:
            return ctypes.wstring_at(source.value)
        finally:
            self._api[2].CoTaskMemFree(source)

    def _on_navigation_completed(self, _sender: Any, args: Any) -> None:
        is_success = ctypes.c_int()
        result = _com_method(
            args, _NAVIGATION_COMPLETED_GET_SUCCESS, _HRESULT,
            (ctypes.POINTER(ctypes.c_int),), ctypes.byref(is_success),
        )
        if result < 0:
            self._navigation_state = (
                f"NAVIGATION_COMPLETED_EVENT_FAILED_HRESULT=0x{result & 0xffffffff:08X}"
            )
            if not self._startup_ready:
                self._fail(NativeWebView2Error(
                    self._navigation_state, code="WEBVIEW2_NAVIGATION_FAILED", hresult=result,
                ))
            return
        if not is_success.value:
            web_error = ctypes.c_int(-1)
            status_result = _com_method(
                args, _NAVIGATION_COMPLETED_GET_WEB_ERROR_STATUS, _HRESULT,
                (ctypes.POINTER(ctypes.c_int),), ctypes.byref(web_error),
            )
            status = (
                str(web_error.value) if status_result >= 0
                else f"unavailable; HRESULT=0x{status_result & 0xffffffff:08X}"
            )
            self._navigation_state = f"NAVIGATION_COMPLETED_FAILED_WEB_ERROR_STATUS={status}"
            if not self._startup_ready:
                self._fail(NativeWebView2Error(
                    self._navigation_state, code="WEBVIEW2_NAVIGATION_FAILED",
                ))
            return
        try:
            source = self._read_core_source()
            parsed, expected = urlsplit(source), urlsplit(self.url)
            expected_path = expected.path or "/"
            is_homepage = (
                is_loopback_url(source, expected_port=self.port)
                and parsed.path == expected_path
                and parsed.query == expected.query
            )
        except BaseException as exc:
            self._navigation_state = f"NAVIGATION_COMPLETED_SOURCE_ERROR={type(exc).__name__}"
            if not self._startup_ready:
                self._fail(exc)
            return
        if not is_homepage:
            self._navigation_state = "NAVIGATION_COMPLETED_OUTSIDE_INITIAL_HOMEPAGE"
            if not self._startup_ready:
                self._fail(NativeWebView2Error(
                    "WebView2 completed navigation but not to the expected local homepage"
                ))
            return
        self._navigation_state = "LOCAL_HOMEPAGE_NAVIGATION_COMPLETED"
        if not self._startup_ready:
            self._startup_ready = True
            if self.hwnd and self._api:
                self._api[0].KillTimer(self.hwnd, TIMER_STARTUP)
                self._queue_tray_notice()

    def _on_new_window(self, _sender: Any, args: Any) -> None:
        result = _com_method(
            args, _NEW_WINDOW_REQUESTED_PUT_HANDLED, _HRESULT, (ctypes.c_int,), 1,
        )
        if result < 0:
            raise NativeWebView2Error("A WebView2 popup could not be blocked")

    def _on_web_resource_requested(self, _sender: Any, args: Any) -> None:
        request = ctypes.c_void_p()
        result = _com_method(
            args, _WEB_RESOURCE_REQUESTED_GET_REQUEST, _HRESULT,
            (ctypes.POINTER(ctypes.c_void_p),), ctypes.byref(request),
        )
        if result < 0 or not request.value:
            if request.value:
                _release_com(request)
            raise NativeWebView2Error("The WebView2 request URL could not be inspected")
        try:
            uri = ctypes.c_void_p()
            result = _com_method(
                request, _WEB_RESOURCE_REQUEST_GET_URI, _HRESULT,
                (ctypes.POINTER(ctypes.c_void_p),), ctypes.byref(uri),
            )
            if result < 0 or not uri.value:
                raise NativeWebView2Error("The WebView2 request URL could not be inspected")
            try:
                requested = ctypes.wstring_at(uri.value)
            finally:
                self._api[2].CoTaskMemFree(uri)
            if not should_block_web_resource(requested, expected_port=self.port):
                return
            response = ctypes.c_void_p()
            result = _com_method(
                self.environment, _ENV_CREATE_WEB_RESOURCE_RESPONSE, _HRESULT,
                (ctypes.c_void_p, ctypes.c_int, ctypes.c_wchar_p, ctypes.c_wchar_p,
                 ctypes.POINTER(ctypes.c_void_p)),
                None, 403, "Blocked", "Content-Length: 0", ctypes.byref(response),
            )
            if result < 0 or not response.value:
                if response.value:
                    _release_com(response)
                raise NativeWebView2Error("A blocked WebView2 request could not be completed safely")
            try:
                result = _com_method(
                    args, _WEB_RESOURCE_REQUESTED_PUT_RESPONSE, _HRESULT,
                    (ctypes.c_void_p,), response,
                )
                if result < 0:
                    raise NativeWebView2Error(
                        "A blocked WebView2 request could not be completed safely"
                    )
            finally:
                _release_com(response)
        finally:
            _release_com(request)

    def _on_process_failed(self, _sender: Any, _args: Any) -> None:
        self._fail(NativeWebView2Error(
            "The WebView2 renderer process failed", code="WEBVIEW2_RENDERER_FAILED",
        ))

    def _client_bounds(self) -> _RECT:
        rect = _RECT()
        if self.hwnd and not self._api[0].GetClientRect(self.hwnd, ctypes.byref(rect)):
            raise NativeWebView2Error("The native WebView2 window bounds are unavailable")
        return rect

    def _build_menu(self) -> int | None:
        if not self.menu:
            return None
        user32 = self._api[0]
        root = user32.CreateMenu()
        if not root:
            raise NativeWebView2Error("The Paper menu could not be created")
        for menu in self.menu:
            popup = user32.CreatePopupMenu()
            if not popup:
                raise NativeWebView2Error("The Paper menu could not be created")
            for action in getattr(menu, "items", ()):
                command_id = self._next_menu_id
                self._next_menu_id += 1
                if not user32.AppendMenuW(popup, 0, command_id, action.title):
                    raise NativeWebView2Error("The Paper menu action could not be added")
                self._menu_actions[command_id] = action.function
            if not user32.AppendMenuW(root, 0x0010, ctypes.cast(popup, ctypes.c_void_p).value, menu.title):
                raise NativeWebView2Error("The Paper menu could not be attached")
        return root

    def _handle_message(self, hwnd: int, message: int, wparam: int, lparam: int) -> int | None:
        user32 = self._api[0]
        if self._taskbar_created_message and message == self._taskbar_created_message:
            self._add_tray_icon(recovering=True)
            return 0
        if message == WM_APP_TRAY:
            event = (lparam & 0xFFFF) if self._tray_version_4 else lparam
            if event in {WM_LBUTTONUP, WM_LBUTTONDBLCLK, NIN_SELECT, NIN_KEYSELECT}:
                self.show()
                return 0
            if event in {WM_RBUTTONUP, WM_CONTEXTMENU}:
                self._show_tray_menu(hwnd)
                return 0
            return 0
        if message == WM_APP_SHOW:
            user32.ShowWindow(hwnd, SW_RESTORE)
            user32.ShowWindow(hwnd, SW_SHOW)
            user32.SetForegroundWindow(hwnd)
            return 0
        if message == WM_APP_TRAY_NOTICE:
            self._show_tray_notice()
            return 0
        if message == WM_CLOSE:
            can_hide_on_close = self.tray_available
            try:
                results = self.events.closing.fire()
            except BaseException as exc:
                self._fail(exc)
                return 0
            if any(value is False for value in results):
                # The safe-exit confirmation can run a nested message loop.
                # A tray recovery during it must not hide a cancelled exit.
                if can_hide_on_close and self.tray_available:
                    user32.ShowWindow(hwnd, SW_HIDE)
                else:
                    # Never leave a background owner hidden when the shell
                    # could not provide its reopen path.
                    self.show()
            else:
                user32.DestroyWindow(hwnd)
            return 0
        if message == WM_SIZE:
            if self.controller:
                rect = self._client_bounds()
                result = _com_method(
                    self.controller, _CONTROLLER_PUT_BOUNDS, _HRESULT, (_RECT,), rect,
                )
                if result < 0:
                    self._fail(NativeWebView2Error("WebView2 could not follow the window size"))
            return 0
        if message == WM_GETMINMAXINFO and lparam:
            info = ctypes.cast(lparam, ctypes.POINTER(_MINMAXINFO)).contents
            info.ptMinTrackSize.x, info.ptMinTrackSize.y = self.min_size
            return 0
        if message == WM_COMMAND:
            action = self._menu_actions.get(wparam & 0xFFFF)
            if action is not None:
                try:
                    action()
                except BaseException as exc:
                    self._fail(exc)
            return 0
        if message == WM_TIMER and wparam == TIMER_STARTUP and not self._startup_ready:
            self._fail(NativeWebView2Error(
                "WebView2 did not complete the local homepage navigation within "
                f"30 seconds (state={self._navigation_state})",
                code="WEBVIEW2_STARTUP_TIMEOUT",
            ))
            return 0
        if message == WM_APP_FATAL:
            user32.DestroyWindow(hwnd)
            return 0
        if message == WM_DESTROY:
            self._remove_tray_icon()
            self._cleanup_controller()
            self._closed = True
            try:
                self.events.closed.fire()
            finally:
                user32.PostQuitMessage(0)
            return 0
        return None

    def _load_tray_icon(self) -> int:
        user32, kernel32, _ole32 = self._api
        load_image = user32.LoadImageW
        shared = LR_DEFAULTSIZE | LR_SHARED
        # PyInstaller embeds the product icon in the executable as a group
        # resource. Fall back to the standard application icon for source runs.
        for instance, resource_id in (
            (kernel32.GetModuleHandleW(None), 1), (None, 32512),
        ):
            icon = load_image(
                instance, ctypes.c_void_p(resource_id), IMAGE_ICON, 0, 0, shared,
            )
            if icon:
                return int(icon)
        raise NativeWebView2Error(
            "Windows could not load an icon for the notification area", code="TRAY_ICON_LOAD_FAILED",
        )

    def _queue_tray_notice(self) -> None:
        if (self._startup_ready and self._tray_failure is not None
                and not self._tray_notice_shown and self.hwnd and self._api):
            self._api[0].PostMessageW(self.hwnd, WM_APP_TRAY_NOTICE, 0, 0)

    def _record_tray_failure(self, code: str, *, observed_last_error: int | None = None) -> None:
        self._tray_installed = False
        self._tray_version_4 = False
        failure: dict[str, Any] = {"code": code}
        if observed_last_error is not None:
            # Shell_NotifyIconW documents BOOL only, not GetLastError. This is
            # diagnostic context and must never be classified as the cause.
            failure["observed_last_error"] = observed_last_error
        if failure != self._tray_failure:
            self._tray_notice_shown = False
        self._tray_failure = failure
        if self.hwnd and self._api:
            self._api[0].SetWindowTextW(
                self.hwnd, f"托盘不可用，关闭窗口将安全退出 [{code}] — {self.title}",
            )
            self.show()
            self._queue_tray_notice()

    def _show_tray_notice(self) -> None:
        if (self.tray_available or self._tray_failure is None or self._tray_notice_shown
                or not self._startup_ready or not self.hwnd or not self._api):
            return
        self._tray_notice_shown = True
        detail = {
            "TRAY_ICON_ADD_FAILED": "Windows 未接受托盘图标注册。",
            "TRAY_ICON_LOAD_FAILED": "Windows 未能加载托盘图标。",
            "TRAY_SHELL_UNAVAILABLE": "Windows 托盘接口不可用。",
            "TRAY_RESTART_WATCH_FAILED": "无法监听任务栏重启，托盘后台入口不可用。",
        }.get(self._tray_failure["code"], "Windows 托盘功能不可用。")
        message = (
            f"{detail}\n\n主窗口可以继续使用，但不能关闭到托盘后台运行。"
            "关闭窗口将进入安全退出流程。\n"
            "如需后台运行，请先安全退出，再重新打开应用重试。\n\n"
            f"诊断代码：{self._tray_failure['code']}"
        )
        self._api[0].MessageBoxW(self.hwnd, message, "QuantVista · 托盘不可用", 0x00000030)

    def _add_tray_icon(self, *, recovering: bool = False) -> None:
        if self.hwnd is None or self._api is None:
            return
        if recovering:
            # Explorer has discarded the previous icon, even if re-adding it
            # fails before Shell_NotifyIconW is reached.
            self._tray_installed = False
            self._tray_version_4 = False
        if self._shell_api is None:
            try:
                shell32 = ctypes.WinDLL("shell32", use_last_error=True)
                shell32.Shell_NotifyIconW.argtypes = [
                    ctypes.c_uint, ctypes.POINTER(_NOTIFYICONDATAW),
                ]
                shell32.Shell_NotifyIconW.restype = ctypes.c_int
                self._shell_api = shell32
            except (OSError, AttributeError):
                self._record_tray_failure("TRAY_SHELL_UNAVAILABLE")
                return
        if not self._taskbar_created_message:
            self._taskbar_created_message = self._api[0].RegisterWindowMessageW("TaskbarCreated")
            if not self._taskbar_created_message:
                self._record_tray_failure("TRAY_RESTART_WATCH_FAILED")
                return
        if self._tray_data is None:
            data = _NOTIFYICONDATAW()
            data.cbSize = ctypes.sizeof(_NOTIFYICONDATAW)
            data.hWnd = ctypes.c_void_p(self.hwnd)
            data.uID = TRAY_ICON_ID
            data.uFlags = NIF_MESSAGE | NIF_ICON | NIF_TIP
            data.uCallbackMessage = WM_APP_TRAY
            try:
                data.hIcon = ctypes.c_void_p(self._load_tray_icon())
            except NativeWebView2Error:
                self._record_tray_failure("TRAY_ICON_LOAD_FAILED")
                return
            data.szTip = self.title[:127]
            self._tray_data = data
        if not self._shell_api.Shell_NotifyIconW(NIM_ADD, ctypes.byref(self._tray_data)):
            self._record_tray_failure("TRAY_ICON_ADD_FAILED", observed_last_error=ctypes.get_last_error())
            return
        self._tray_installed = True
        had_failure = self._tray_failure is not None
        self._tray_failure = None
        self._tray_notice_shown = False
        if had_failure:
            self._api[0].SetWindowTextW(self.hwnd, self.title)
        self._tray_data.uTimeoutOrVersion = NOTIFYICON_VERSION_4
        self._tray_version_4 = bool(self._shell_api.Shell_NotifyIconW(
            NIM_SETVERSION, ctypes.byref(self._tray_data),
        ))

    def _remove_tray_icon(self) -> None:
        if not self._tray_installed or self._shell_api is None or self._tray_data is None:
            return
        try:
            self._shell_api.Shell_NotifyIconW(NIM_DELETE, ctypes.byref(self._tray_data))
        finally:
            self._tray_installed = False

    def _show_tray_menu(self, hwnd: int) -> None:
        user32 = self._api[0]
        popup = user32.CreatePopupMenu()
        if not popup:
            return
        try:
            if not user32.AppendMenuW(
                popup, 0, TRAY_OPEN_COMMAND, "打开 QuantVista",
            ):
                raise NativeWebView2Error("The notification area menu could not be created")
            if self.tray_exit_callback is not None:
                if not user32.AppendMenuW(popup, MF_SEPARATOR, 0, None):
                    raise NativeWebView2Error("The notification area menu could not be created")
                if not user32.AppendMenuW(
                    popup, 0, TRAY_EXIT_COMMAND, "安全退出并关闭后台…",
                ):
                    raise NativeWebView2Error("The notification area menu could not be created")
            point = _POINT()
            user32.GetCursorPos(ctypes.byref(point))
            user32.SetForegroundWindow(hwnd)
            command = user32.TrackPopupMenu(
                popup, TPM_RIGHTBUTTON | TPM_RETURNCMD,
                point.x, point.y, 0, hwnd, None,
            )
            if command == TRAY_OPEN_COMMAND:
                self.show()
            elif command == TRAY_EXIT_COMMAND and self.tray_exit_callback is not None:
                self.tray_exit_callback()
        finally:
            user32.DestroyMenu(popup)
            user32.PostMessageW(hwnd, WM_NULL, 0, 0)

    def _wndproc(self, hwnd: int, message: int, wparam: int, lparam: int) -> int:
        result = self._handle_message(hwnd, message, wparam, lparam)
        if result is not None:
            return result
        return self._api[0].DefWindowProcW(hwnd, message, wparam, lparam)

    def _create_window(self) -> None:
        global _window_class_registered
        user32, kernel32, ole32 = self._api
        class_name = "AstraQuantNextWebView2Host"
        if not _window_class_registered:
            with _window_class_lock:
                if not _window_class_registered:
                    @_WNDPROC
                    def window_proc(hwnd, message, wparam, lparam):
                        instance = _windows.get(int(hwnd or 0))
                        if instance is None:
                            return user32.DefWindowProcW(hwnd, message, wparam, lparam)
                        try:
                            return instance._wndproc(hwnd, message, wparam, lparam)
                        except BaseException as exc:
                            instance._fail(exc)
                            return 0

                    self._window_proc = window_proc
                    wc = _WNDCLASSEXW()
                    wc.cbSize = ctypes.sizeof(_WNDCLASSEXW)
                    wc.lpfnWndProc = window_proc
                    wc.hInstance = kernel32.GetModuleHandleW(None)
                    wc.lpszClassName = class_name
                    if not user32.RegisterClassExW(ctypes.byref(wc)):
                        error = ctypes.get_last_error()
                        # ERROR_CLASS_ALREADY_EXISTS is safe only for this exact
                        # class name and compatible process-local WndProc.
                        if error != 1410:
                            raise NativeWebView2Error(f"Win32 window class registration failed ({error})")
                    _window_class_registered = True
        menu_handle = self._build_menu()
        hwnd = user32.CreateWindowExW(
            0, class_name, self.title, WS_OVERLAPPEDWINDOW,
            CW_USEDEFAULT, CW_USEDEFAULT, self.width, self.height,
            None, menu_handle, kernel32.GetModuleHandleW(None), None,
        )
        if not hwnd:
            raise NativeWebView2Error(f"Win32 WebView2 window creation failed ({ctypes.get_last_error()})")
        self.hwnd = int(hwnd)
        _windows[self.hwnd] = self
        self._add_tray_icon()
        if menu_handle:
            user32.SetMenu(hwnd, menu_handle)
            user32.DrawMenuBar(hwnd)

    def _begin_environment(self) -> None:
        loader, _path = _load_loader()
        create = loader.CreateCoreWebView2EnvironmentWithOptions
        create.argtypes = [ctypes.c_wchar_p, ctypes.c_wchar_p, ctypes.c_void_p, ctypes.c_void_p]
        create.restype = _HRESULT
        handler = self._new_handler(
            _IID_ENVIRONMENT_COMPLETED,
            (_HRESULT, ctypes.c_void_p),
            self._on_environment,
        )
        try:
            self.user_data_folder.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise NativeWebView2Error(
                "The WebView2 user-data folder is not writable", code="WEBVIEW2_PROFILE_UNWRITABLE",
            ) from exc
        self._navigation_state = "ENVIRONMENT_PENDING"
        result = create(None, str(self.user_data_folder), None, handler.pointer)
        if result < 0:
            raise NativeWebView2Error(
                f"WebView2 environment start failed (HRESULT 0x{result & 0xffffffff:08X})",
                code="WEBVIEW2_ENVIRONMENT_FAILED", hresult=result,
            )

    def _cleanup_controller(self) -> None:
        if self._com_cleanup_done:
            return
        self._com_cleanup_done = True
        for core, slot, token in reversed(self._event_tokens):
            try:
                _com_method(core, slot, _HRESULT, (_EVENT_REGISTRATION_TOKEN,), token)
            except BaseException:
                pass
        self._event_tokens.clear()
        controller, core, environment = self.controller, self.core, self.environment
        self.controller = None
        self.core = None
        self.environment = None
        if controller is not None:
            try:
                _com_method(controller, _CONTROLLER_CLOSE, _HRESULT, ())
            except BaseException:
                pass
        for pointer in (core, controller, environment):
            try:
                _release_com(pointer)
            except BaseException:
                pass

    def start(self) -> None:
        if self._started:
            raise NativeWebView2Error("A native WebView2 window can only be started once")
        self._started = True
        preflight()
        self._api = _win_api()
        result = self._api[2].CoInitializeEx(None, COINIT_APARTMENTTHREADED)
        if result < 0:
            raise NativeWebView2Error(
                f"WebView2 requires a COM STA thread (HRESULT 0x{result & 0xffffffff:08X})"
            )
        self._com_initialized = True
        try:
            self._create_window()
            if not self._api[0].SetTimer(self.hwnd, TIMER_STARTUP, STARTUP_TIMEOUT_MS, None):
                raise NativeWebView2Error(
                    "The WebView2 startup deadline could not be armed", code="WEBVIEW2_STARTUP_TIMER_FAILED",
                )
            self._api[0].ShowWindow(self.hwnd, SW_SHOW)
            self._begin_environment()
            message = _MSG()
            while True:
                state = self._api[0].GetMessageW(ctypes.byref(message), None, 0, 0)
                if state == -1:
                    raise NativeWebView2Error("The native WebView2 message loop failed")
                if state == 0:
                    break
                self._api[0].TranslateMessage(ctypes.byref(message))
                self._api[0].DispatchMessageW(ctypes.byref(message))
            if self._fatal is not None:
                raise self._fatal
        finally:
            if self.hwnd:
                hwnd = self.hwnd
                self._remove_tray_icon()
                try:
                    self._api[0].DestroyWindow(hwnd)
                except BaseException:
                    pass
                if not self._closed:
                    self._cleanup_controller()
                _windows.pop(hwnd, None)
                self.hwnd = None
            if self._com_initialized:
                self._api[2].CoUninitialize()
                self._com_initialized = False

    def show(self) -> None:
        if self.hwnd and self._api:
            self._api[0].PostMessageW(self.hwnd, WM_APP_SHOW, 0, 0)

    def hide(self) -> None:
        if self.hwnd and self._api:
            if self.tray_available:
                self._api[0].ShowWindow(self.hwnd, SW_HIDE)
            else:
                self.show()

    def destroy(self) -> None:
        if self.hwnd and self._api:
            self._api[0].PostMessageW(self.hwnd, WM_CLOSE, 0, 0)


def create_window(
    title: str,
    url: str,
    *,
    width: int = 1280,
    height: int = 820,
    min_size: tuple[int, int] = (960, 640),
    menu: list[Any] | None = None,
    user_data_folder: str | Path | None = None,
    tray_exit_callback: Callable[[], Any] | None = None,
    **_unused: Any,
) -> NativeWindow:
    if user_data_folder is None:
        raise NativeWebView2Error("An explicit WebView2 user-data folder is required")
    return NativeWindow(
        title, url, width=width, height=height, min_size=min_size,
        menu=menu or [], user_data_folder=user_data_folder,
        tray_exit_callback=tray_exit_callback,
    )


def start() -> None:
    global _pending_window
    # Desktop creates exactly one window for each foreground process.
    window = next((item for item in tuple(_windows.values())), None)
    if window is None:
        # create_window runs before start; HWND is intentionally created on the
        # STA thread inside NativeWindow.start.
        window = _pending_window
    if window is None:
        raise NativeWebView2Error("create_window must be called before start")
    try:
        window.start()
    finally:
        if _pending_window is window:
            _pending_window = None


_pending_window: NativeWindow | None = None
_create_window_impl = create_window


def create_window(*args: Any, **kwargs: Any) -> NativeWindow:  # type: ignore[no-redef]
    global _pending_window
    if _pending_window is not None and not _pending_window._closed:
        raise NativeWebView2Error("Only one foreground WebView2 window is supported per process")
    _pending_window = _create_window_impl(*args, **kwargs)
    return _pending_window
