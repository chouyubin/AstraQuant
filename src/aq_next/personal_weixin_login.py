"""Manage the official OpenClaw Weixin login process for the desktop."""
from __future__ import annotations

import base64
import codecs
import ctypes
from ctypes import wintypes
from io import BytesIO
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import threading

import segno

_ACTIVE = {"PREPARING", "STARTING", "QR_READY", "SCANNED", "VERIFY_CODE"}
_PREFIX = "PERSONAL_WEIXIN_"
_LINK_LABEL = "若二维码未能显示或无法使用，你可以访问以下链接以继续："
_CHALLENGE = "输入手机微信显示的数字，以继续连接："
_RETRY = "你输入的数字不匹配，请重新输入："
_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_QR_LINK = re.compile(r"https://[^\s<>]{1,2048}", re.ASCII)
_CHANNEL_MISSING = re.compile(
    r'unsupported channel:? ["\x27]?openclaw-weixin\b|channel "openclaw-weixin" does not support login',
    re.I,
)
_SETUP_FAILURES = {
    "SETUP_DOWNLOAD_FAILED", "SETUP_INTEGRITY_FAILED", "SETUP_INSTALL_FAILED",
}
_GATEWAY_FAILURES = {
    "GATEWAY_NOT_READY", "GATEWAY_START_FAILED", "GATEWAY_EXITED", "GATEWAY_CONFIG_INVALID",
}
_AUTH_EXIT_GRACE = 2
_LOGIN_ARGS = ("channels", "login", "--channel", "openclaw-weixin")


def _openclaw_command():
    # Invoke the installed npm entry point directly, without executing .cmd
    # wrappers or searching the working directory.
    path_dirs = [
        Path(item.strip('"')) for item in os.get_exec_path()
        if Path(item.strip('"')).is_absolute()
    ]
    prefixes = []
    if os.environ.get("APPDATA"):
        prefixes.append(Path(os.environ["APPDATA"]) / "npm")
    if os.environ.get("npm_config_prefix"):
        prefixes.append(Path(os.environ["npm_config_prefix"]))
    for directory in (*prefixes, *path_dirs):
        if not directory.is_absolute():
            continue
        for entry in (
            directory / "node_modules" / "openclaw" / "openclaw.mjs",
            directory.parent / "lib" / "node_modules" / "openclaw" / "openclaw.mjs",
        ):
            if not entry.is_file():
                continue
            node = "node.exe" if os.name == "nt" else "node"
            for bin_dir in (directory, *path_dirs):
                executable = bin_dir / node
                if executable.is_file():
                    return [str(executable), str(entry), *_LOGIN_ARGS]
    return None


class _WindowsJob:
    """Enclose the CLI and its descendants before allowing Node to run."""

    def __init__(self):
        class BasicLimit(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class ExtendedLimit(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", BasicLimit),
                ("IoInfo", ctypes.c_uint64 * 6),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel.CreateJobObjectW.restype = wintypes.HANDLE
        kernel.SetInformationJobObject.argtypes = [
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
        ]
        kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        self._kernel = kernel
        self._handle = kernel.CreateJobObjectW(None, None)
        if not self._handle:
            raise ctypes.WinError(ctypes.get_last_error())
        limit = ExtendedLimit()
        limit.BasicLimitInformation.LimitFlags = 0x2000  # KILL_ON_JOB_CLOSE
        if not kernel.SetInformationJobObject(self._handle, 9, ctypes.byref(limit), ctypes.sizeof(limit)):
            error = ctypes.WinError(ctypes.get_last_error())
            self.close()
            raise error

    def attach_and_resume(self, process):
        handle = int(process._handle)  # Popen owns the Windows process handle.
        if not self._kernel.AssignProcessToJobObject(self._handle, handle):
            raise ctypes.WinError(ctypes.get_last_error())
        resume = ctypes.WinDLL("ntdll").NtResumeProcess
        resume.argtypes = [wintypes.HANDLE]
        resume.restype = ctypes.c_long
        status = resume(handle)
        if status:
            raise OSError(f"NtResumeProcess failed ({status:#x})")

    def close(self):
        if self._handle:
            self._kernel.CloseHandle(self._handle)
            self._handle = None


def _launch(command, env=None, *, capture=True):
    job = _WindowsJob() if os.name == "nt" else None
    options = (
        {"creationflags": subprocess.CREATE_NO_WINDOW | 0x00000004}  # CREATE_SUSPENDED
        if job else {"start_new_session": True}
    )
    # Tencent's CLI logger records the scan link at INFO by default.
    env = dict(
        os.environ if env is None else env,
        OPENCLAW_LOG_LEVEL="fatal",
        OPENCLAW_ALLOW_PLUGIN_INSTALL_OVERRIDES="0",
    )
    stdin = subprocess.PIPE if capture else subprocess.DEVNULL
    stdout = subprocess.PIPE if capture else subprocess.DEVNULL
    process = None
    try:
        process = subprocess.Popen(
            command, stdin=stdin, stdout=stdout, stderr=subprocess.STDOUT,
            bufsize=0, env=env, cwd=env.get("OPENCLAW_STATE_DIR"), **options,
        )
        if job:
            job.attach_and_resume(process)
    except OSError:
        if job:
            job.close()
        if process:
            if process.poll() is None:
                process.kill()
            process.wait()
            if capture:
                process.stdin.close()
                process.stdout.close()
        raise
    return process, job


def _stop(process, job):
    if job:
        job.close()
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _qr_data_url(link):
    output = BytesIO()
    segno.make_qr(link).save(output, kind="png", scale=6, border=4)
    return "data:image/png;base64," + base64.b64encode(output.getvalue()).decode("ascii")


class WeixinQrLogin:
    def __init__(self, *, timeout=500, prepare=None, prepare_timeout=1200, on_connected=None):
        self._lock = threading.RLock()
        self._timeout = timeout
        self._prepare = prepare
        self._prepare_timeout = prepare_timeout
        self._on_connected = on_connected
        self._cancel = threading.Event()
        self._state = "IDLE"
        self._session_id = None
        self._qr = None
        self._error = None
        self._worker = None
        self._timer = None
        self._process = None
        self._job = None
        self._closed = False

    def _snapshot(self, error=None):
        result = {"state": self._state, "session_id": self._session_id}
        if self._qr:
            result["qr_data_url"] = self._qr
        if error or self._error:
            result["error"] = _PREFIX + (error or self._error)
        return result

    def _set(self, state, error=None, qr=None):
        self._state, self._error, self._qr = state, error, qr

    def start(self):
        with self._lock:
            if self._closed:
                return self._snapshot("QR_START_FAILED")
            if self._worker is not None and self._worker.is_alive():
                return self._snapshot()
            self._session_id = secrets.token_urlsafe(24)
            self._cancel = threading.Event()
            self._set("PREPARING" if self._prepare else "STARTING")
            self._start_deadline(preparing=bool(self._prepare))
            self._worker = threading.Thread(target=self._run, daemon=True)
            self._worker.start()
            return self._snapshot()

    def status(self):
        with self._lock:
            return self._snapshot()

    def verify(self, session_id, code):
        with self._lock:
            if not session_id or session_id != self._session_id or self._state != "VERIFY_CODE":
                return self._snapshot("QR_SESSION_MISMATCH")
            if not isinstance(code, str) or not re.fullmatch(r"[0-9]{1,16}", code):
                return self._snapshot("QR_INVALID_CODE")
            try:
                self._process.stdin.write(code.encode("ascii") + b"\n")
            except OSError:
                self._set("FAILED", "QR_FAILED")
                self._stop()
            else:
                self._set("SCANNED")
            return self._snapshot()

    def cancel(self, session_id):
        with self._lock:
            if not session_id or session_id != self._session_id:
                return self._snapshot("QR_SESSION_MISMATCH")
            if self._state in _ACTIVE:
                self._set("CANCELLED")
                self._stop()
            return self._snapshot()

    def close(self, timeout=5) -> bool:
        with self._lock:
            self._closed = True
            if self._state in _ACTIVE:
                self._set("CANCELLED")
            self._stop()
            worker = self._worker
        if worker is None:
            return True
        if worker is threading.current_thread():
            return False
        worker.join(timeout=max(timeout, 0))
        return not worker.is_alive()

    def _start_deadline(self, *, preparing):
        if self._timer:
            self._timer.cancel()
        timeout = self._prepare_timeout if preparing else self._timeout
        self._timer = threading.Timer(timeout, self._expire, args=(self._session_id, preparing))
        self._timer.daemon = True
        self._timer.start()

    def _expire(self, session_id, preparing):
        with self._lock:
            if session_id != self._session_id or self._state not in _ACTIVE:
                return
            if preparing != (self._state == "PREPARING"):
                return
            self._set("FAILED", "QR_PREPARE_TIMEOUT" if preparing else "QR_TIMEOUT")
            self._stop()

    def _stop(self):
        self._cancel.set()
        self._stop_process()

    def _stop_process(self):
        if self._process is not None:
            _stop(self._process, self._job)
            self._process = None

    def _run(self):
        from aq_next.personal_weixin_install import WeixinSetupError

        process = None
        error = "QR_START_FAILED"
        try:
            env = None
            if self._prepare:
                error = "QR_PREPARE_FAILED"
                prefix, env = self._prepare(self._cancel)
                command = [*prefix, *_LOGIN_ARGS]
                with self._lock:
                    if self._state != "PREPARING":
                        return
                    self._set("STARTING")
                    self._start_deadline(preparing=False)
                error = "QR_START_FAILED"
            else:
                command = _openclaw_command()
                if not command:
                    error = "OPENCLAW_MISSING"
                    return
            with self._lock:
                if self._state not in _ACTIVE:
                    return
            process, job = _launch(command, env)
            with self._lock:
                self._process, self._job = process, job
                if self._state not in _ACTIVE:
                    self._stop()
            error = "QR_FAILED"
            error = self._consume(process)
        except WeixinSetupError as exc:
            code = exc.code.removeprefix(_PREFIX)
            if code in _SETUP_FAILURES:
                error = code
        except (OSError, RuntimeError, ValueError, segno.DataOverflowError):
            pass
        finally:
            with self._lock:
                self._stop()
            if process:
                process.wait()
                process.stdout.close()
                process.stdin.close()
            with self._lock:
                self._timer.cancel()
                authenticated = self._state in _ACTIVE and error is None
                if authenticated:
                    self._set("SCANNED")
            if authenticated and self._on_connected:
                error = self._complete_connection()
            with self._lock:
                if self._state in _ACTIVE:
                    self._set("FAILED" if error else "CONNECTED", error)
                self._job = None

    def _complete_connection(self):
        try:
            result = self._on_connected()
        except (OSError, RuntimeError, ValueError):
            return "QR_CREDENTIALS_UNAVAILABLE"
        if isinstance(result, str):
            code = result.removeprefix(_PREFIX)
            if code in _GATEWAY_FAILURES:
                return code
        if result is True or result is None:
            return None
        return "QR_CREDENTIALS_UNAVAILABLE"

    def _consume(self, process):
        force_cleanup = threading.Event()
        grace = threading.Timer(_AUTH_EXIT_GRACE, self._finish_authenticated, args=(process, force_cleanup))
        grace.daemon = True
        try:
            return self._consume_output(process, grace, force_cleanup)
        finally:
            grace.cancel()

    def _finish_authenticated(self, process, force_cleanup):
        with self._lock:
            if self._process is process and self._state in _ACTIVE:
                if process.poll() is None:
                    force_cleanup.set()
                self._stop_process()

    def _consume_output(self, process, grace, force_cleanup):
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        pending = ""
        expect_url = connected = False
        error = "QR_FAILED"
        while chunk := process.stdout.read(4096):
            pending += decoder.decode(chunk)
            segments = pending.split("\n")
            pending = segments.pop()[-8192:]
            for segment in segments:
                line = _ANSI.sub("", segment).strip()
                if expect_url and _QR_LINK.fullmatch(line):
                    qr = _qr_data_url(line)
                    self._update("QR_READY", qr=qr)
                expect_url = line == _LINK_LABEL
                if "二维码已过期，正在刷新" in line or "二维码已更新，请重新扫描" in line:
                    self._update("STARTING")
                elif "正在验证" in line:
                    self._update("SCANNED")
                if "已将此 OpenClaw 连接到微信。" == line or "已连接过此 OpenClaw，无需重复连接。" in line:
                    if not connected:
                        connected = True
                        grace.start()
                elif "保存账号数据失败:" in line:
                    error = "QR_SAVE_FAILED"
                elif "登录超时，请重试。" in line:
                    error = "QR_TIMEOUT"
                elif _CHANNEL_MISSING.search(line):
                    error = "CHANNEL_MISSING"
                self._challenge(line)
            # The official requester waits for stdin without a trailing newline.
            if self._challenge(_ANSI.sub("", pending)):
                pending = ""
        exit_code = process.wait()
        if connected and error == "QR_FAILED" and (exit_code == 0 or force_cleanup.is_set()):
            return None
        return error

    def _challenge(self, text):
        if _RETRY not in text and _CHALLENGE not in text:
            return False
        with self._lock:
            if self._state in {"QR_READY", "SCANNED", "VERIFY_CODE"}:
                self._set("VERIFY_CODE", "QR_INVALID_CODE" if _RETRY in text else None)
        return True

    def _update(self, state, error=None, qr=None):
        with self._lock:
            if self._state in _ACTIVE:
                self._set(state, error, qr)
