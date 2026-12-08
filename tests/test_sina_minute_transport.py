from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
import requests

from aq_next.data.akshare_free_market_data import (
    AKSHARE_PROVIDER_ID,
    AkshareAshareProvider,
    FreeMarketDataError,
    _SINA_MAX_BODY_BYTES,
    _SINA_MINUTE_URL,
    _VerifiedSinaMinuteClient,
)
from aq_next.data import sina_minute_worker
from aq_next.data.sina_minute_worker import _run_worker_process
from aq_next.data.sina_minute_worker import _worker_environment


def _row(**overrides):
    return {
        "day": "2026-09-24 10:01:00",
        "open": "10.00",
        "high": "10.20",
        "low": "9.90",
        "close": "10.10",
        "volume": "10000",
        "amount": "101000",
        **overrides,
    }


class _Response:
    def __init__(self, body: bytes, *, headers=None):
        self.body = body
        self.headers = headers or {}

    def raise_for_status(self):
        return None

    def iter_content(self, *, chunk_size):
        assert chunk_size == 64 * 1024
        for offset in range(0, len(self.body), chunk_size):
            yield self.body[offset:offset + chunk_size]


class _Session:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if self.error:
            raise self.error
        return self.response


def _encoded(callback="_aqn_sh600519_1", rows=None):
    return f"var {callback}=({json.dumps(rows if rows is not None else [_row()])});".encode()


def _client_for(response, *, monotonic=None):
    session = _Session(response=response)
    client = _VerifiedSinaMinuteClient(
        session_factory=lambda: session,
        monotonic=monotonic,
    )
    return client, session


def test_sina_request_has_fixed_verified_bounded_transport_and_raw_contract():
    body = _encoded()
    response = _Response(body, headers={"Content-Length": str(len(body))})
    client, session = _client_for(response)

    rows = client.fetch_direct("sh600519", 1)

    assert rows == ({
        "day": "2026-09-24 10:01:00", "open": "10.00", "high": "10.20",
        "low": "9.90", "close": "10.10", "volume": "10000", "amount": "101000",
    },)
    assert len(session.calls) == 1
    url, kwargs = session.calls[0]
    assert url.startswith(_SINA_MINUTE_URL + "/var%20_aqn_sh600519_1=")
    assert kwargs["params"] == {"symbol": "sh600519", "scale": "1", "ma": "no", "datalen": "1970"}
    assert kwargs["timeout"] == (3.0, 2.0)
    assert kwargs["verify"] is True
    assert kwargs["allow_redirects"] is False
    assert kwargs["stream"] is True


@pytest.mark.parametrize(
    "body",
    (
        b"{\"day\":\"2026-09-24 10:01:00\"}",
        b"var _aqn_other=([]);",
        b"var _aqn_sh600519_1=(not-json);",
        b"var _aqn_sh600519_1=([]); trailing",
        b"\xff",
    ),
)
def test_sina_jsonp_must_be_valid_and_match_the_requested_callback(body):
    client, _session = _client_for(_Response(body))

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_INVALID"


def test_sina_jsonp_accepts_declared_gbk_and_one_bounded_ascii_comment():
    row = {**_row(), "备注": "浦发银行"}
    body = f"/*{ 'x' * 40}*/var _aqn_sh600519_1=({json.dumps([row], ensure_ascii=False)});".encode("gbk")
    response = _Response(body, headers={"Content-Type": "application/javascript; charset=gbk"})
    client, _session = _client_for(response)

    quotes = client.fetch_direct("sh600519", 1)

    assert quotes == (row,)


def test_sina_jsonp_accepts_quoted_charset_and_quoted_unrelated_parameter():
    headers = {"Content-Type": 'application/javascript; x="a; charset=gbk"; charset="utf-8"'}
    client, _session = _client_for(_Response(_encoded(), headers=headers))

    assert client.fetch_direct("sh600519", 1) == (_row(),)


@pytest.mark.parametrize(
    "headers",
    (
        {"Content-Type": "application/javascript; charset=utf-16"},
        {"Content-Type": "application/javascript; charset=utf-8; charset=gbk"},
        {"Content-Type": "application/javascript; charset=utf-8; charset*=us-ascii''gbk"},
        {"Content-Type": "application/javascript; charset=utf-8; charset*0*=us-ascii''gb; charset*1*=k"},
        {"Content-Type": "application/javascript; charset*=us-ascii''gbk"},
        {"Content-Type": 'application/javascript; x="a; charset=gbk"; charset=utf-16'},
        {"Content-Type": "nonsense; charset=utf-8"},
        {"Content-Type": "application/javascript, text/plain; charset=utf-8"},
        {"Content-Type": "application/javascript; x="},
        {"Content-Type": "application/javascript; x=abc,def"},
        {"Content-Type": "application/javascript; x=(abc)"},
        {"Content-Type": "application/javascript;\u00a0charset=utf-8"},
    ),
)
def test_sina_rejects_unsupported_or_ambiguous_declared_charset(headers):
    client, _session = _client_for(_Response(_encoded(), headers=headers))

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_INVALID"


@pytest.mark.parametrize(
    "prefix",
    (
        "window.location='x';",
        "/*" + "x" * 300 + "*/",
        "/* nested /* comment */",
    ),
)
def test_sina_rejects_executable_or_unbounded_jsonp_preamble(prefix):
    body = (prefix + _encoded().decode("utf-8")).encode("utf-8")
    client, _session = _client_for(_Response(body))

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_INVALID"


def test_sina_preamble_comment_limit_includes_both_delimiters():
    accepted_prefix = "/*" + "x" * 252 + "*/"
    accepted, _session = _client_for(_Response((accepted_prefix + _encoded().decode()).encode()))
    assert accepted.fetch_direct("sh600519", 1) == (_row(),)

    rejected_prefix = "/*" + "x" * 253 + "*/"
    rejected, _session = _client_for(_Response((rejected_prefix + _encoded().decode()).encode()))
    with pytest.raises(FreeMarketDataError) as caught:
        rejected.fetch_direct("sh600519", 1)
    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_INVALID"


def test_sina_body_size_is_bounded_before_json_parsing():
    client, _session = _client_for(
        _Response(b"x" * (_SINA_MAX_BODY_BYTES + 1), headers={"Content-Length": str(_SINA_MAX_BODY_BYTES + 1)})
    )

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE"


def test_sina_stream_without_a_length_header_is_still_size_bounded():
    client, _session = _client_for(_Response(b"x" * (_SINA_MAX_BODY_BYTES + 1)))

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE"


def test_sina_total_body_deadline_fails_closed():
    ticks = iter((0.0, 9.0))
    client, _session = _client_for(_Response(_encoded()), monotonic=lambda: next(ticks))

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_TIMEOUT"


def test_sina_socket_timeout_is_classified_and_not_retried():
    session = _Session(error=requests.exceptions.ReadTimeout("fixture"))
    client = _VerifiedSinaMinuteClient(session_factory=lambda: session)

    with pytest.raises(FreeMarketDataError) as caught:
        client.fetch_direct("sh600519", 1)

    assert caught.value.code == "FREE_DATA_INTRADAY_TIMEOUT"
    assert len(session.calls) == 1


def test_absolute_worker_deadline_kills_and_reaps_the_blocked_child(tmp_path):
    import ctypes
    import os
    import subprocess
    import sys
    import time
    from ctypes import wintypes

    child_processes = []

    def start_child(*args, **kwargs):
        child = subprocess.Popen(*args, **kwargs)
        child_processes.append(child)
        return child

    pid_path = tmp_path / "worker.pid"
    nonce = uuid4().hex
    worker_code = (
        "import json,os,pathlib,sys,time; "
        "pathlib.Path(sys.argv[1]).write_text(json.dumps({"
        "'pid':os.getpid(),'ppid':os.getppid(),'nonce':sys.argv[2]}),encoding='ascii'); "
        "time.sleep(30)"
    )
    started = time.monotonic()
    owned_worker_pid = None
    try:
        with pytest.raises(FreeMarketDataError) as caught:
            _run_worker_process(
                [sys.executable, "-c", worker_code, str(pid_path), nonce],
                deadline=started + 3.0,
                environment=_worker_environment(frozen=False),
                popen_factory=start_child,
            )

        assert caught.value.code == "FREE_DATA_INTRADAY_TIMEOUT"
        assert time.monotonic() - started < 5
        assert len(child_processes) == 1
        assert child_processes[0].poll() is not None
        assert pid_path.is_file(), "worker did not report its actual process id"
        report = json.loads(pid_path.read_text(encoding="ascii"))
        assert report["nonce"] == nonce
        assert type(report["pid"]) is int and report["pid"] > 0
        assert type(report["ppid"]) is int and report["ppid"] > 0
        owned_worker_pid = report["pid"]
        if os.name == "nt":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            open_process = kernel32.OpenProcess
            open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            open_process.restype = wintypes.HANDLE
            get_exit_code = kernel32.GetExitCodeProcess
            get_exit_code.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
            get_exit_code.restype = wintypes.BOOL
            close_handle = kernel32.CloseHandle
            close_handle.argtypes = (wintypes.HANDLE,)
            close_handle.restype = wintypes.BOOL
            handle = open_process(0x00100000 | 0x00001000, False, owned_worker_pid)
            if handle:
                try:
                    exit_code = wintypes.DWORD()
                    assert get_exit_code(handle, ctypes.byref(exit_code))
                    assert exit_code.value != 259, "actual Python worker is still running"
                finally:
                    close_handle(handle)
            else:
                assert ctypes.get_last_error() == 87, "could not verify that actual worker exited"
    finally:
        # This PID came only from the disposable child command above. Clean up
        # that owned process if a failing assertion catches a redirector leak.
        if owned_worker_pid is None and pid_path.is_file():
            try:
                report = json.loads(pid_path.read_text(encoding="ascii"))
                if report.get("nonce") == nonce and type(report.get("pid")) is int:
                    owned_worker_pid = report["pid"]
            except (OSError, ValueError, TypeError):
                pass
        if os.name == "nt" and owned_worker_pid is not None:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            open_process = kernel32.OpenProcess
            open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            open_process.restype = wintypes.HANDLE
            get_exit_code = kernel32.GetExitCodeProcess
            get_exit_code.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
            get_exit_code.restype = wintypes.BOOL
            terminate_process = kernel32.TerminateProcess
            terminate_process.argtypes = (wintypes.HANDLE, wintypes.UINT)
            terminate_process.restype = wintypes.BOOL
            close_handle = kernel32.CloseHandle
            close_handle.argtypes = (wintypes.HANDLE,)
            close_handle.restype = wintypes.BOOL
            handle = open_process(0x0001 | 0x1000, False, owned_worker_pid)
            if handle:
                try:
                    exit_code = wintypes.DWORD()
                    if get_exit_code(handle, ctypes.byref(exit_code)) and exit_code.value == 259:
                        terminate_process(handle, 1)
                finally:
                    close_handle(handle)


def test_frozen_worker_environment_preserves_only_pyinstaller_child_markers(monkeypatch):
    import os
    import sys
    from pathlib import Path

    monkeypatch.setenv("PATH", "C:\\Windows")
    monkeypatch.setenv("_PYI_APPLICATION_HOME_DIR", "C:\\Temp\\_MEI123")
    monkeypatch.setenv("_PYI_ARCHIVE_FILE", "C:\\Apps\\Astra.exe")
    monkeypatch.setenv("_PYI_PARENT_PROCESS_LEVEL", "1")
    monkeypatch.setenv("_PYI_UNRELATED_MARKER", "do-not-forward")
    monkeypatch.setenv("API_KEY", "do-not-forward")
    monkeypatch.setenv("PYTHONPATH", "C:\\Parent\\Source")
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "0")
    monkeypatch.setenv("PYTHONPYCACHEPREFIX", "C:\\ambient-cache")
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    monkeypatch.setattr(sys, "pycache_prefix", "C:\\effective-cache")

    frozen = _worker_environment(frozen=True)
    source = _worker_environment(frozen=False)

    assert frozen["_PYI_APPLICATION_HOME_DIR"] == "C:\\Temp\\_MEI123"
    assert frozen["_PYI_ARCHIVE_FILE"] == "C:\\Apps\\Astra.exe"
    assert frozen["_PYI_PARENT_PROCESS_LEVEL"] == "1"
    assert not any(key.startswith("_PYI_") and key not in {
        "_PYI_APPLICATION_HOME_DIR", "_PYI_ARCHIVE_FILE", "_PYI_PARENT_PROCESS_LEVEL",
    } for key in frozen)
    assert not any(key.startswith("_PYI_") for key in source)
    assert "API_KEY" not in frozen and "API_KEY" not in source
    assert "PYTHONDONTWRITEBYTECODE" not in frozen
    assert "PYTHONPYCACHEPREFIX" not in frozen
    assert source["PYTHONDONTWRITEBYTECODE"] == "1"
    assert source["PYTHONPYCACHEPREFIX"] == "C:\\effective-cache"
    source_root = str(Path(sina_minute_worker.__file__).resolve().parents[2])
    assert source["PYTHONPATH"].split(os.pathsep) == [source_root, "C:\\Parent\\Source"]

    # A false/absent effective setting must clear stale ambient values rather
    # than silently changing the child relative to the parent interpreter.
    monkeypatch.setattr(sys, "dont_write_bytecode", False)
    monkeypatch.setattr(sys, "pycache_prefix", None)
    source_without_flags = _worker_environment(frozen=False)
    assert "PYTHONDONTWRITEBYTECODE" not in source_without_flags
    assert "PYTHONPYCACHEPREFIX" not in source_without_flags


@pytest.mark.skipif(__import__("os").name != "nt", reason="PyInstaller onefile process-tree behavior is Windows-specific")
def test_frozen_onefile_worker_timeout_kills_actual_worker_process(tmp_path):
    import ctypes
    import importlib.util
    from pathlib import Path
    import subprocess
    import sys
    from ctypes import wintypes

    if importlib.util.find_spec("PyInstaller") is None:
        pytest.skip("PyInstaller is not installed")

    root = Path(__file__).resolve().parents[1]
    script = tmp_path / "sina_onefile_fixture.py"
    dist = tmp_path / "dist"
    work = tmp_path / "work"
    spec = tmp_path / "spec"
    worker_pid_path = tmp_path / "worker.pid"
    launch_pid_path = tmp_path / "launch.pid"
    report_path = tmp_path / "report.json"
    script.write_text(
        """from __future__ import annotations
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.sina_minute_worker import _run_worker_process, _worker_environment

mode, worker_pid_path, launch_pid_path, report_path = sys.argv[1:]
worker_pid_path, launch_pid_path, report_path = map(Path, (worker_pid_path, launch_pid_path, report_path))
if mode == '--aqn-fixture-worker':
    worker_pid_path.write_text(str(os.getpid()), encoding='ascii')
    time.sleep(30)
elif mode == '--aqn-fixture-parent':
    launched = []
    def record_popen(*args, **kwargs):
        process = subprocess.Popen(*args, **kwargs)
        launched.append(process.pid)
        launch_pid_path.write_text(str(process.pid), encoding='ascii')
        return process
    started = time.monotonic()
    code = None
    try:
        _run_worker_process(
            [sys.executable, '--aqn-fixture-worker', str(worker_pid_path), str(launch_pid_path), str(report_path)],
            deadline=started + 3.0,
            environment=_worker_environment(frozen=True),
            popen_factory=record_popen,
        )
    except FreeMarketDataError as exc:
        code = exc.code
    report_path.write_text(json.dumps({
        'code': code,
        'launch_pid': launched[0] if launched else None,
        'worker_pid': worker_pid_path.read_text(encoding='ascii') if worker_pid_path.exists() else None,
        'elapsed': time.monotonic() - started,
    }), encoding='utf-8')
else:
    raise SystemExit(3)
""",
        encoding="utf-8",
    )
    build = subprocess.run(
        [
            sys.executable, "-m", "PyInstaller", "--noconfirm", "--onefile", "--noconsole",
            "--name", "sina_onefile_fixture", "--distpath", str(dist), "--workpath", str(work),
            "--specpath", str(spec), "--paths", str(root / "src"), str(script),
        ],
        cwd=root,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert build.returncode == 0, build.stdout + "\n" + build.stderr

    executable = dist / "sina_onefile_fixture.exe"
    result = subprocess.run(
        [str(executable), "--aqn-fixture-parent", str(worker_pid_path), str(launch_pid_path), str(report_path)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + "\n" + result.stderr
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["code"] == "FREE_DATA_INTRADAY_TIMEOUT"
    assert report["launch_pid"] is not None
    assert report["worker_pid"] is not None
    assert int(report["worker_pid"]) == report["launch_pid"]
    assert report["elapsed"] < 6
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    open_process = kernel32.OpenProcess
    open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    open_process.restype = wintypes.HANDLE
    get_exit_code = kernel32.GetExitCodeProcess
    get_exit_code.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    get_exit_code.restype = wintypes.BOOL
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = (wintypes.HANDLE,)
    close_handle.restype = wintypes.BOOL
    handle = open_process(0x00100000 | 0x00001000, False, int(report["worker_pid"]))
    if handle:
        try:
            exit_code = wintypes.DWORD()
            assert get_exit_code(handle, ctypes.byref(exit_code))
            assert exit_code.value != 259, "timed-out onefile worker is still running"
        finally:
            close_handle(handle)
    else:
        assert ctypes.get_last_error() == 87, "could not verify that the worker process exited"


def test_worker_batch_round_trip_uses_exact_symbol_scope_and_bounded_result(monkeypatch):
    monkeypatch.setattr(
        _VerifiedSinaMinuteClient,
        "fetch_direct",
        lambda self, symbol, period: (_row(day="2026-09-24 10:02:00"),),
    )

    def run_worker(command, *, deadline, environment):
        del deadline, environment
        request_path, result_path = command[-2:]
        assert sina_minute_worker.worker_main([request_path, result_path]) == 0
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", run_worker)

    rows = sina_minute_worker.fetch_sina_minute_batch(("sh600519", "sz000001"), 1)

    assert set(rows) == {"sh600519", "sz000001"}
    assert rows["sh600519"][0]["day"] == "2026-09-24 10:02:00"


def test_worker_batch_forwards_one_caller_deadline_and_rejects_expiry_before_launch(monkeypatch):
    import time

    monkeypatch.setattr(
        _VerifiedSinaMinuteClient,
        "fetch_direct",
        lambda self, symbol, period: (_row(day="2026-09-24 10:02:00"),),
    )
    received_deadlines = []

    def run_worker(command, *, deadline, environment):
        del environment
        received_deadlines.append(deadline)
        request_path, result_path = command[-2:]
        assert sina_minute_worker.worker_main([request_path, result_path]) == 0
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", run_worker)
    requested_deadline = time.monotonic() + 10.0
    rows = sina_minute_worker.fetch_sina_minute_batch(
        ("sh600519",), 1, deadline=requested_deadline,
    )
    assert rows["sh600519"][0]["day"] == "2026-09-24 10:02:00"
    assert received_deadlines == [requested_deadline]

    received_deadlines.clear()
    with pytest.raises(FreeMarketDataError) as expired:
        sina_minute_worker.fetch_sina_minute_batch(
            ("sh600519",), 1, deadline=time.monotonic() - 1.0,
        )
    assert expired.value.code == "FREE_DATA_INTRADAY_TIMEOUT"
    assert received_deadlines == []


def test_worker_main_rejects_extra_or_oversized_request_fields(tmp_path):
    request = tmp_path / "request.json"
    result = tmp_path / "result.json"
    request.write_text(json.dumps({"symbols": ["sh600519"], "period": 1, "extra": True}), encoding="utf-8")

    assert sina_minute_worker.worker_main([str(request), str(result)]) == 0
    assert json.loads(result.read_text(encoding="utf-8")) == {
        "ok": False, "rows": "FREE_DATA_INTRADAY_WORKER_FAILED",
    }


def test_minute_adapter_validates_quotes_and_never_calls_akshare_minute_wrapper():
    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace(
        stock_zh_a_minute=lambda **_kwargs: (_ for _ in ()).throw(AssertionError("vendor wrapper called"))
    )
    provider._minute_client = SimpleNamespace(fetch=lambda _symbol, _period: (_row(),))

    quote = provider.fetch_intraday(("600519.SH",), minutes=1)[0]

    assert quote.instrument_id == "CN.SH.600519"
    assert quote.symbol == "600519"
    assert quote.source == "SINA"
    assert quote.adjustment == "RAW_AKSHARE_SINA"
    assert quote.volume == 10_000
    assert quote.amount == "101000"
    assert provider.provider_id == AKSHARE_PROVIDER_ID


def test_minute_adapter_requires_the_explicit_deadline_batch_capability():
    calls = []
    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace()
    provider._minute_client = SimpleNamespace(
        fetch_many=lambda *_args, **_kwargs: calls.append("called") or {},
    )
    import time

    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_intraday(("600519.SH",), minutes=1, deadline=time.monotonic() + 5.0)
    assert caught.value.code == "FREE_DATA_INTRADAY_DEADLINE_UNSUPPORTED"
    assert calls == []


def test_minute_adapter_passes_deadline_to_a_qualified_batch_client():
    import time

    class BoundedBatch:
        supports_absolute_deadline = True

        def __init__(self):
            self.deadlines = []

        def fetch_many(self, symbols, period, *, deadline=None):
            self.deadlines.append(deadline)
            assert symbols == ("sh600519",)
            assert period == 1
            return {"sh600519": (_row(),)}

    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace()
    provider._minute_client = BoundedBatch()
    deadline = time.monotonic() + 5.0

    quote = provider.fetch_intraday(("600519.SH",), minutes=1, deadline=deadline)[0]

    assert quote.instrument_id == "CN.SH.600519"
    assert provider._minute_client.deadlines == [deadline]


@pytest.mark.parametrize(
    ("rows", "code"),
    (
        (("not-a-row",), "FREE_DATA_SCHEMA_CHANGED"),
        ((_row(day="2026-09-24 25:61:00"),), "FREE_DATA_EVENT_TIME_INVALID"),
        ((_row(day="2026-02-30 10:01:00"),), "FREE_DATA_EVENT_TIME_INVALID"),
        ((_row(open="11", high="10.5", low="9", close="10"),), "FREE_DATA_OHLC_INVALID"),
        ((_row(volume="NaN"),), "FREE_DATA_VOLUME_INVALID"),
        ((_row(amount="Infinity"),), "FREE_DATA_VALUE_INVALID"),
        ((_row(amount="1e3000000"),), "FREE_DATA_VALUE_INVALID"),
        ((_row(amount="1e-3000000"),), "FREE_DATA_VALUE_INVALID"),
        ((_row(volume="1e3000000"),), "FREE_DATA_VOLUME_INVALID"),
        ((_row(volume="1e-3000000"),), "FREE_DATA_VOLUME_INVALID"),
        ((_row(), _row()), "FREE_DATA_DUPLICATE_ROW"),
    ),
)
def test_minute_adapter_rejects_malformed_or_duplicate_rows(rows, code):
    provider = object.__new__(AkshareAshareProvider)
    provider._minute_client = SimpleNamespace(fetch=lambda _symbol, _period: rows)

    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_intraday(("600519.SH",), minutes=1)

    assert caught.value.code == code


def test_minute_adapter_rejects_duplicate_and_invalid_security_scope_before_io():
    provider = object.__new__(AkshareAshareProvider)
    calls = []
    provider._minute_client = SimpleNamespace(fetch=lambda *args: calls.append(args) or (_row(),))

    for symbols in (("600519", "600519.SH"), (), ("920001.BJ",)):
        with pytest.raises(FreeMarketDataError):
            provider.fetch_intraday(symbols, minutes=1)

    assert calls == []
