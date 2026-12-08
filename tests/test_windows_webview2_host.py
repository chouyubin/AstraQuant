import ctypes
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next import desktop, windows_webview2


def _address(pointer):
    return pointer.value if isinstance(pointer, ctypes.c_void_p) else pointer


def _write_pointer(destination, value):
    ctypes.cast(destination, ctypes.POINTER(ctypes.c_void_p)).contents.value = value


def _write_int(destination, value):
    ctypes.cast(destination, ctypes.POINTER(ctypes.c_int)).contents.value = value


def test_webview2_origin_policy_allows_same_origin_routes_and_userdata(tmp_path):
    port = 43123
    assert ctypes.sizeof(windows_webview2._EVENT_REGISTRATION_TOKEN) == 8
    assert windows_webview2.is_loopback_url(f"http://127.0.0.1:{port}/")
    for url in (
        f"http://127.0.0.1:{port}/workbench.js",
        f"http://127.0.0.1:{port}/api/market-data?symbol=600519.SH",
        f"http://127.0.0.1:{port}/api/market?symbol=600519.SH",
        f"blob:http://127.0.0.1:{port}/local-resource",
        "data:image/png;base64,AA==",
        "about:blank",
    ):
        assert not windows_webview2.should_block_web_resource(url, expected_port=port)
    for url in (
        "https://example.com/chart.js",
        f"http://127.0.0.1:{port + 1}/workbench.js",
        "blob:https://example.com/remote-resource",
        "file:///C:/Windows/win.ini",
    ):
        assert windows_webview2.should_block_web_resource(url, expected_port=port)

    calls = {}
    host = SimpleNamespace(__aq_next_backend__="win32-webview2")

    def create_window(title, url, **kwargs):
        calls.update(title=title, url=url, **kwargs)
        return SimpleNamespace()

    host.create_window = create_window
    desktop._create_host_window(
        host, profile_root=tmp_path, title="Paper", url=f"http://127.0.0.1:{port}/",
    )
    assert calls["user_data_folder"] == Path(tmp_path).absolute() / "webview2-user-data"


def test_official_event_handler_iids_match_webview2_sdk():
    expected = (
        (windows_webview2._IID_CONTROLLER_COMPLETED, "6C4819F3-C9B7-4260-8127-C9F5BDE7F68C"),
        (windows_webview2._IID_NAVIGATION_STARTING, "9ADBE429-F36D-432B-9DDC-F8881FBD76E3"),
        (windows_webview2._IID_NAVIGATION_COMPLETED, "D33A35BF-1C49-4F98-93AB-006E0533FE1C"),
        (windows_webview2._IID_NEW_WINDOW_REQUESTED, "D4C185FE-C81C-4989-97AF-2D3FA7AB5651"),
        (windows_webview2._IID_PROCESS_FAILED, "79E0AEA4-990B-42D9-AA1D-0FCC2E5BC7F1"),
        (windows_webview2._IID_WEB_RESOURCE_REQUESTED, "AB00B74C-15F1-4646-80E8-E76341D25D71"),
    )
    for actual, value in expected:
        assert windows_webview2._guid_bytes(actual) == windows_webview2._guid_bytes(
            windows_webview2._GUID.from_text(value)
        )


def test_com_references_abi_slots_bounds_and_navigation_readiness(monkeypatch, tmp_path):
    env_ptr, controller_ptr, core_ptr, event_args_ptr = 0x1000, 0x2000, 0x3000, 0x4000
    calls = []
    add_refs = {}
    releases = {}
    token_value = 10
    source_buffer = ctypes.create_unicode_buffer("http://127.0.0.1:43123/")

    def com_method(pointer, slot, result_type, argument_types, *args):
        nonlocal token_value
        address = _address(pointer)
        calls.append((address, slot, argument_types, args))
        if slot == 1:
            add_refs[address] = add_refs.get(address, 0) + 1
            return add_refs[address] + 1
        if slot == 2:
            releases[address] = releases.get(address, 0) + 1
            return 1
        if address == env_ptr and slot == windows_webview2._ENV_CREATE_CONTROLLER:
            return 0
        if address == controller_ptr and slot == windows_webview2._CONTROLLER_GET_CORE_WEBVIEW2:
            _write_pointer(args[0], core_ptr)
            return 0
        if address == core_ptr and slot in {
            windows_webview2._CORE_NAVIGATION_STARTING_ADD,
            windows_webview2._CORE_NAVIGATION_COMPLETED_ADD,
            windows_webview2._CORE_NEW_WINDOW_REQUESTED_ADD,
            windows_webview2._CORE_PROCESS_FAILED_ADD,
            windows_webview2._CORE_WEB_RESOURCE_REQUESTED_ADD,
        }:
            ctypes.cast(
                args[1], ctypes.POINTER(windows_webview2._EVENT_REGISTRATION_TOKEN)
            ).contents.value = token_value
            token_value += 1
            return 0
        if address == core_ptr and slot == windows_webview2._CORE_ADD_WEB_RESOURCE_REQUESTED_FILTER:
            return 0
        if address == controller_ptr and slot == windows_webview2._CONTROLLER_PUT_BOUNDS:
            assert argument_types == (windows_webview2._RECT,)
            assert isinstance(args[0], windows_webview2._RECT)
            return 0
        if address == controller_ptr and slot == windows_webview2._CONTROLLER_PUT_IS_VISIBLE:
            return 0
        if address == core_ptr and slot == windows_webview2._CORE_NAVIGATE:
            return 0
        if address == event_args_ptr and slot == windows_webview2._NAVIGATION_COMPLETED_GET_SUCCESS:
            _write_int(args[0], 1)
            return 0
        if address == core_ptr and slot == 4:  # get_Source returns a CoTaskMem string.
            _write_pointer(args[0], ctypes.cast(source_buffer, ctypes.c_void_p).value)
            return 0
        if slot in {
            windows_webview2._CORE_NAVIGATION_STARTING_REMOVE,
            windows_webview2._CORE_NAVIGATION_COMPLETED_REMOVE,
            windows_webview2._CORE_NEW_WINDOW_REQUESTED_REMOVE,
            windows_webview2._CORE_PROCESS_FAILED_REMOVE,
            windows_webview2._CORE_WEB_RESOURCE_REQUESTED_REMOVE,
            windows_webview2._CONTROLLER_CLOSE,
        }:
            return 0
        raise AssertionError(f"unexpected COM call address={address:#x} slot={slot}")

    freed_strings = []
    window = windows_webview2.NativeWindow(
        "Paper", "http://127.0.0.1:43123/", width=800, height=600,
        min_size=(640, 480), menu=[], user_data_folder=tmp_path / "userdata",
    )
    window._api = (SimpleNamespace(KillTimer=lambda *_args: None), None,
                   SimpleNamespace(CoTaskMemFree=lambda value: freed_strings.append(value.value)))
    monkeypatch.setattr(windows_webview2, "_com_method", com_method)

    window._on_environment(0, ctypes.c_void_p(env_ptr))
    window._on_controller(0, ctypes.c_void_p(controller_ptr))
    assert window._navigation_state == "NAVIGATE_ACCEPTED_WAITING_FOR_COMPLETION"
    assert not window._startup_ready

    called_slots = {(address, slot) for address, slot, _types, _args in calls}
    assert (env_ptr, windows_webview2._ENV_CREATE_CONTROLLER) in called_slots
    assert (controller_ptr, windows_webview2._CONTROLLER_GET_CORE_WEBVIEW2) in called_slots
    assert (core_ptr, windows_webview2._CORE_ADD_WEB_RESOURCE_REQUESTED_FILTER) in called_slots
    assert {
        (core_ptr, windows_webview2._CORE_NAVIGATION_STARTING_ADD),
        (core_ptr, windows_webview2._CORE_NAVIGATION_COMPLETED_ADD),
        (core_ptr, windows_webview2._CORE_NEW_WINDOW_REQUESTED_ADD),
        (core_ptr, windows_webview2._CORE_PROCESS_FAILED_ADD),
        (core_ptr, windows_webview2._CORE_WEB_RESOURCE_REQUESTED_ADD),
    } <= called_slots
    bounds_call = next(
        call for call in calls
        if call[0] == controller_ptr and call[1] == windows_webview2._CONTROLLER_PUT_BOUNDS
    )
    assert bounds_call[2] == (windows_webview2._RECT,)
    assert isinstance(bounds_call[3][0], windows_webview2._RECT)

    window._on_navigation_completed(None, ctypes.c_void_p(event_args_ptr))
    assert window._startup_ready
    assert window._navigation_state == "LOCAL_HOMEPAGE_NAVIGATION_COMPLETED"
    assert freed_strings

    remote_uri = ctypes.create_unicode_buffer("https://example.com/outside")

    def denied_navigation_method(pointer, slot, result_type, argument_types, *args):
        address = _address(pointer)
        calls.append((address, slot, argument_types, args))
        if address == 0x6000 and slot == windows_webview2._NAVIGATION_STARTING_GET_URI:
            _write_pointer(args[0], ctypes.cast(remote_uri, ctypes.c_void_p).value)
            return 0
        if address == 0x6000 and slot == windows_webview2._NAVIGATION_STARTING_PUT_CANCEL:
            return 0
        if address == 0x5000 and slot == windows_webview2._NEW_WINDOW_REQUESTED_PUT_HANDLED:
            return 0
        raise AssertionError(f"unexpected navigation COM call address={address:#x} slot={slot}")

    original_method = windows_webview2._com_method
    monkeypatch.setattr(windows_webview2, "_com_method", denied_navigation_method)
    window._on_navigation_starting(None, ctypes.c_void_p(0x6000))
    window._on_new_window(None, ctypes.c_void_p(0x5000))
    assert (0x6000, windows_webview2._NAVIGATION_STARTING_PUT_CANCEL) in {
        (address, slot) for address, slot, _types, _args in calls
    }
    assert (0x5000, windows_webview2._NEW_WINDOW_REQUESTED_PUT_HANDLED) in {
        (address, slot) for address, slot, _types, _args in calls
    }
    monkeypatch.setattr(windows_webview2, "_com_method", original_method)

    window._cleanup_controller()
    release_count_after_close = dict(releases)
    window._cleanup_controller()
    assert releases == release_count_after_close
    assert add_refs == {env_ptr: 1, controller_ptr: 1}
    assert releases == {core_ptr: 1, controller_ptr: 1, env_ptr: 1}
    assert (controller_ptr, windows_webview2._CONTROLLER_CLOSE) in {
        (address, slot) for address, slot, _types, _args in calls
    }


def test_navigation_failure_retains_web_error_status(monkeypatch, tmp_path):
    window = windows_webview2.NativeWindow(
        "Paper", "http://127.0.0.1:43123/", width=800, height=600,
        min_size=(640, 480), menu=[], user_data_folder=tmp_path / "userdata",
    )
    window.core = ctypes.c_void_p(0x6100)

    def failed_navigation_method(_pointer, slot, _result_type, _argument_types, *args):
        if slot == windows_webview2._NAVIGATION_COMPLETED_GET_SUCCESS:
            _write_int(args[0], 0)
            return 0
        if slot == windows_webview2._NAVIGATION_COMPLETED_GET_WEB_ERROR_STATUS:
            _write_int(args[0], 12007)
            return 0
        raise AssertionError(f"unexpected navigation completion slot {slot}")

    monkeypatch.setattr(windows_webview2, "_com_method", failed_navigation_method)
    window._on_navigation_completed(None, ctypes.c_void_p(0x6200))
    assert window._navigation_state == "NAVIGATION_COMPLETED_FAILED_WEB_ERROR_STATUS=12007"
    assert "12007" in str(window._fatal)


def test_web_resource_request_and_response_references_are_released(monkeypatch, tmp_path):
    env_ptr, args_ptr, request_ptr, response_ptr = 0x5100, 0x5200, 0x5300, 0x5400
    freed_strings = []
    released = []
    calls = []
    current_url = ["http://127.0.0.1:43123/api/market-data?symbol=600519.SH"]
    uri_buffers = []

    def com_method(pointer, slot, _result_type, _argument_types, *args):
        address = _address(pointer)
        calls.append((address, slot, args))
        if address == args_ptr and slot == windows_webview2._WEB_RESOURCE_REQUESTED_GET_REQUEST:
            _write_pointer(args[0], request_ptr)
            return 0
        if address == request_ptr and slot == windows_webview2._WEB_RESOURCE_REQUEST_GET_URI:
            uri = ctypes.create_unicode_buffer(current_url[0])
            uri_buffers.append(uri)
            _write_pointer(args[0], ctypes.cast(uri, ctypes.c_void_p).value)
            return 0
        if address == env_ptr and slot == windows_webview2._ENV_CREATE_WEB_RESOURCE_RESPONSE:
            _write_pointer(args[-1], response_ptr)
            return 0
        if address == args_ptr and slot == windows_webview2._WEB_RESOURCE_REQUESTED_PUT_RESPONSE:
            assert _address(args[0]) == response_ptr
            return 0
        if slot == 2:
            released.append(address)
            return 1
        raise AssertionError(f"unexpected COM call address={address:#x} slot={slot}")

    window = windows_webview2.NativeWindow(
        "Paper", "http://127.0.0.1:43123/", width=800, height=600,
        min_size=(640, 480), menu=[], user_data_folder=tmp_path / "userdata",
    )
    window.environment = ctypes.c_void_p(env_ptr)
    window._api = (None, None, SimpleNamespace(CoTaskMemFree=lambda value: freed_strings.append(value.value)))
    monkeypatch.setattr(windows_webview2, "_com_method", com_method)

    window._on_web_resource_requested(None, ctypes.c_void_p(args_ptr))
    assert released == [request_ptr]
    assert not any(address == env_ptr and slot == windows_webview2._ENV_CREATE_WEB_RESOURCE_RESPONSE
                   for address, slot, _args in calls)
    assert not any(address == args_ptr and slot == windows_webview2._WEB_RESOURCE_REQUESTED_PUT_RESPONSE
                   for address, slot, _args in calls)

    current_url[0] = "https://example.com/remote.js"
    window._on_web_resource_requested(None, ctypes.c_void_p(args_ptr))
    assert released == [request_ptr, response_ptr, request_ptr]
    assert (env_ptr, windows_webview2._ENV_CREATE_WEB_RESOURCE_RESPONSE) in {
        (address, slot) for address, slot, _args in calls
    }
    assert (args_ptr, windows_webview2._WEB_RESOURCE_REQUESTED_PUT_RESPONSE) in {
        (address, slot) for address, slot, _args in calls
    }
    assert len(freed_strings) == 2


def _tray_host(tmp_path):
    calls = []
    user32 = SimpleNamespace(
        RegisterWindowMessageW=lambda _name: 0xC123,
        SetWindowTextW=lambda _hwnd, text: calls.append(("title", text)),
        PostMessageW=lambda _hwnd, message, *_args: calls.append(("post", message)),
        ShowWindow=lambda _hwnd, mode: calls.append(("show", mode)),
        SetForegroundWindow=lambda _hwnd: None,
        MessageBoxW=lambda _hwnd, message, *_args: calls.append(("notice", message)),
        KillTimer=lambda *_args: None,
    )
    window = windows_webview2.NativeWindow(
        "Paper", "http://127.0.0.1:43123/", width=800, height=600,
        min_size=(640, 480), menu=[], user_data_folder=tmp_path / "userdata",
    )
    window.hwnd = 123
    window._api = (user32, SimpleNamespace(GetModuleHandleW=lambda _name: 1), None)
    window._load_tray_icon = lambda: 7
    window._shell_api = SimpleNamespace(Shell_NotifyIconW=lambda *_args: 0)
    return window, user32, calls


def test_tray_add_failure_keeps_startup_visible_and_warns_after_navigation(monkeypatch, tmp_path):
    window, user32, calls = _tray_host(tmp_path)
    user32.CreateWindowExW = lambda *_args: 123
    user32.SetTimer = lambda *_args: 1
    user32.DestroyWindow = lambda _hwnd: calls.append(("destroy",))
    ole32 = SimpleNamespace(CoInitializeEx=lambda *_args: 0, CoUninitialize=lambda: None)
    api = (user32, window._api[1], ole32)
    window._build_menu = lambda: None
    window.hwnd = None
    monkeypatch.setattr(windows_webview2, "_window_class_registered", True)
    monkeypatch.setattr(windows_webview2, "preflight", lambda: None)
    monkeypatch.setattr(windows_webview2, "_win_api", lambda: api)
    monkeypatch.setattr(ctypes, "get_last_error", lambda: 5, raising=False)

    def successful_navigation(_pointer, slot, _result_type, _argument_types, *args):
        assert slot == windows_webview2._NAVIGATION_COMPLETED_GET_SUCCESS
        _write_int(args[0], 1)
        return 0

    monkeypatch.setattr(windows_webview2, "_com_method", successful_navigation)
    window._read_core_source = lambda: window.url

    def begin_environment():
        calls.append(("environment",))
        assert ("show", windows_webview2.SW_SHOW) in calls
        assert not any(call[0] == "notice" for call in calls)
        assert not window.tray_available
        assert window.tray_failure == {"code": "TRAY_ICON_ADD_FAILED", "observed_last_error": 5}
        window._on_navigation_completed(None, None)

    window._begin_environment = begin_environment

    def end_loop(*_args):
        assert ("post", windows_webview2.WM_APP_TRAY_NOTICE) in calls
        window._handle_message(123, windows_webview2.WM_APP_TRAY_NOTICE, 0, 0)
        return 0

    user32.GetMessageW = end_loop
    window.start()
    assert window._fatal is None
    title = next(call[1] for call in calls if call[0] == "title")
    assert "托盘不可用，关闭窗口将安全退出" in title
    assert "TRAY_ICON_ADD_FAILED" in title
    notice = next(call[1] for call in calls if call[0] == "notice")
    assert "重新打开应用重试" in notice
    assert "last-error" not in notice
    assert "拒绝访问" not in notice
    assert calls.index(("environment",)) < next(i for i, call in enumerate(calls) if call[0] == "notice")


@pytest.mark.parametrize("failure", ["icon", "shell", "restart_watch"])
def test_tray_setup_failure_has_specific_nonfatal_status(monkeypatch, tmp_path, failure):
    window, user32, _calls = _tray_host(tmp_path)
    expected = {
        "icon": "TRAY_ICON_LOAD_FAILED",
        "shell": "TRAY_SHELL_UNAVAILABLE",
        "restart_watch": "TRAY_RESTART_WATCH_FAILED",
    }
    if failure == "icon":
        def missing_icon():
            raise windows_webview2.NativeWebView2Error("private-path-must-not-appear")
        window._load_tray_icon = missing_icon
    elif failure == "shell":
        window._shell_api = None
        def missing_shell(*_args, **_kwargs):
            raise OSError("private-path-must-not-appear")
        monkeypatch.setattr(ctypes, "WinDLL", missing_shell, raising=False)
    else:
        user32.RegisterWindowMessageW = lambda _name: 0
    window._add_tray_icon()
    assert not window.tray_available
    assert window.tray_failure == {"code": expected[failure]}
    assert window._fatal is None
    exposed = window.tray_failure
    exposed["code"] = "external mutation"
    assert window.tray_failure["code"] == expected[failure]


def test_tray_recovery_updates_availability_and_blocks_hidden_orphan(monkeypatch, tmp_path):
    window, _user32, calls = _tray_host(tmp_path)
    monkeypatch.setattr(ctypes, "get_last_error", lambda: 5, raising=False)
    succeeds = [True]
    window._shell_api.Shell_NotifyIconW = lambda command, _data: (
        succeeds[0] if command == windows_webview2.NIM_ADD else 0
    )
    window._add_tray_icon()
    assert window.tray_available
    assert not window._tray_version_4  # Legacy notification callbacks remain usable.
    window.hide()
    assert ("show", windows_webview2.SW_HIDE) in calls
    calls.clear()
    succeeds[0] = False
    window._startup_ready = True
    window._handle_message(123, window._taskbar_created_message, 0, 0)
    assert not window.tray_available
    assert window.tray_failure["code"] == "TRAY_ICON_ADD_FAILED"
    assert calls.index(("post", windows_webview2.WM_APP_SHOW)) < calls.index(
        ("post", windows_webview2.WM_APP_TRAY_NOTICE)
    )
    window.hide()
    window.events.closing += lambda: False
    window._handle_message(123, windows_webview2.WM_CLOSE, 0, 0)
    assert ("show", windows_webview2.SW_HIDE) not in calls
    succeeds[0] = True
    window._handle_message(123, window._taskbar_created_message, 0, 0)
    assert window.tray_available
    assert window.tray_failure is None
    assert ("title", "Paper") in calls
    window._handle_message(123, windows_webview2.WM_APP_TRAY_NOTICE, 0, 0)
    assert not any(call[0] == "notice" for call in calls)
    window._remove_tray_icon()
    assert not window.tray_available


def test_tray_recovery_during_cancelled_exit_does_not_hide_window(tmp_path):
    window, _user32, calls = _tray_host(tmp_path)
    window._shell_api.Shell_NotifyIconW = lambda *_args: 1
    def cancel_exit_after_recovery():
        window._add_tray_icon(recovering=True)
        return False
    window.events.closing += cancel_exit_after_recovery
    assert not window.tray_available
    window._handle_message(123, windows_webview2.WM_CLOSE, 0, 0)
    assert window.tray_available
    assert ("show", windows_webview2.SW_HIDE) not in calls
    assert ("post", windows_webview2.WM_APP_SHOW) in calls
