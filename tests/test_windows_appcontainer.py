from __future__ import annotations

import ctypes
from ctypes import wintypes
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import socket
import stat
import subprocess
import threading
import uuid

import pytest

import aq_next.providers.windows_appcontainer as appcontainer
from aq_next.providers.windows_appcontainer import (
    AppContainerError,
    create_appcontainer_profile,
    delete_appcontainer_profile,
    grant_appcontainer_access,
    run_appcontainer,
)


pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows AppContainer only")
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_OUTPUT_ROOT = _PROJECT_ROOT / "build" / "appcontainer-tests"
_CSC = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")

_WORKER_SOURCE = r'''
using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Threading;

internal static class ControlledWorker
{
    private const UInt32 TOKEN_QUERY = 0x0008;
    private const Int32 TokenIsAppContainer = 29;

    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern Boolean OpenProcessToken(IntPtr process, UInt32 access, out IntPtr token);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern Boolean GetTokenInformation(
        IntPtr token, Int32 informationClass, out Int32 information,
        Int32 informationLength, out Int32 returnLength);

    [DllImport("kernel32.dll")]
    private static extern Boolean CloseHandle(IntPtr handle);

    private static Boolean IsAppContainer()
    {
        IntPtr token;
        if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, out token)) return false;
        try
        {
            Int32 value;
            Int32 returned;
            return GetTokenInformation(token, TokenIsAppContainer, out value, sizeof(Int32), out returned)
                && returned == sizeof(Int32) && value != 0;
        }
        finally { CloseHandle(token); }
    }

    private static Boolean CanRead(String path, String expected)
    {
        try { return File.ReadAllText(path) == expected; }
        catch { return false; }
    }

    private static Boolean CanWrite(String path)
    {
        try { File.WriteAllText(path, "worker-output"); return File.ReadAllText(path) == "worker-output"; }
        catch { return false; }
    }

    private static Boolean CanConnect(Int32 port, out Int32 error)
    {
        error = 0;
        try
        {
            using (TcpClient client = new TcpClient())
            {
                IAsyncResult pending = client.BeginConnect(IPAddress.Loopback, port, null, null);
                if (!pending.AsyncWaitHandle.WaitOne(1500)) { error = 10060; return false; }
                client.EndConnect(pending);
                return client.Connected;
            }
        }
        catch (SocketException failure) { error = failure.ErrorCode; return false; }
        catch { error = -1; return false; }
    }

    private static String Json(Boolean value) { return value ? "true" : "false"; }

    public static Int32 Main(String[] args)
    {
        if (args.Length == 1 && args[0] == "sleep")
        {
            Thread.Sleep(30000);
            return 0;
        }
        if (args.Length == 1 && args[0] == "noread")
        {
            Thread.Sleep(30000);
            return 0;
        }
        if (args.Length == 1 && args[0] == "largeout")
        {
            Console.Write(new String('X', 131072));
            Thread.Sleep(30000);
            return 0;
        }
        if (args.Length == 1 && args[0] == "cwdwrite")
        {
            File.WriteAllText("rename-proof.txt", "worker-output");
            return 0;
        }
        if (args.Length != 4) return 41;
        String request = Console.ReadLine();
        Boolean requestValid = request == "{\"request_id\":\"probe-1\",\"text\":\"ping\"}";
        Boolean allowedRead = CanRead(args[0], "controlled-model-bytes");
        Boolean workWrite = CanWrite(args[1]);
        Boolean deniedReadBlocked = !CanRead(args[2], "bait-secret");
        Boolean deniedWriteBlocked = !CanWrite(args[2]);
        Int32 networkError;
        Boolean networkConnected = CanConnect(Int32.Parse(args[3]), out networkError);
        Console.WriteLine(
            "{\"request_valid\":" + Json(requestValid)
            + ",\"is_appcontainer\":" + Json(IsAppContainer())
            + ",\"allowed_read\":" + Json(allowedRead)
            + ",\"work_write\":" + Json(workWrite)
            + ",\"denied_read_blocked\":" + Json(deniedReadBlocked)
            + ",\"denied_write_blocked\":" + Json(deniedWriteBlocked)
            + ",\"network_connected\":" + Json(networkConnected)
            + ",\"network_error\":" + networkError.ToString() + "}");
        return requestValid ? 0 : 42;
    }
}
'''


@pytest.fixture
def isolated_root():
    _OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    root = (_OUTPUT_ROOT / ("run-" + uuid.uuid4().hex)).resolve()
    root.mkdir()
    created_root = root.resolve(strict=True)
    try:
        yield root
    finally:
        resolved_output = _OUTPUT_ROOT.resolve()
        assert root.exists() and not root.is_symlink()
        assert not (
            getattr(os.lstat(root), "st_file_attributes", 0)
            & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        )
        assert root.resolve(strict=True) == created_root
        assert created_root.parent == resolved_output
        assert created_root.name.startswith("run-")
        shutil.rmtree(root, ignore_errors=False)


def _compile_worker(worker_directory: Path) -> Path:
    if not _CSC.is_file():
        pytest.fail(f"required in-box C# compiler is missing: {_CSC}")
    source = worker_directory / "ControlledWorker.cs"
    executable = worker_directory / "ControlledWorker.exe"
    source.write_text(_WORKER_SOURCE, encoding="utf-8")
    result = subprocess.run(
        [str(_CSC), "/nologo", "/target:exe", f"/out:{executable}", str(source)],
        cwd=worker_directory,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    assert executable.is_file()
    return executable


def _minimal_environment(work: Path) -> dict[str, str]:
    system_root = os.environ["SystemRoot"]
    return {
        "ComSpec": str(Path(system_root) / "System32" / "cmd.exe"),
        "Path": str(Path(system_root) / "System32"),
        "SystemDrive": Path(system_root).drive,
        "SystemRoot": system_root,
        "USERPROFILE": os.environ["USERPROFILE"],
        "LOCALAPPDATA": os.environ["LOCALAPPDATA"],
        "WINDIR": system_root,
        "TEMP": str(work),
        "TMP": str(work),
    }


def _process_is_running(process_id: int) -> bool:
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = wintypes.HANDLE(kernel32.OpenProcess(0x00100000 | 0x1000, False, process_id))
    if not handle.value:
        return False
    try:
        return kernel32.WaitForSingleObject(handle, 0) == 0x00000102
    finally:
        assert kernel32.CloseHandle(handle)


def test_zero_capability_worker_pipe_acl_network_and_handle_boundaries(isolated_root):
    worker_directory = isolated_root / "worker"
    readable = isolated_root / "readable"
    writable = isolated_root / "writable"
    denied = isolated_root / "denied"
    for directory in (worker_directory, readable, writable, denied):
        directory.mkdir()
    profile_name = "AstraQuant.Next.Test." + uuid.uuid4().hex[:20]
    profile = create_appcontainer_profile(profile_name, scope_root=isolated_root)
    listener = None
    try:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        accepted = threading.Event()
        grant_appcontainer_access(
            profile, worker_directory, access="READ_EXECUTE", scope_root=isolated_root
        )
        grant_appcontainer_access(
            profile, readable, access="READ_EXECUTE", scope_root=isolated_root
        )
        grant_appcontainer_access(
            profile, writable, access="MODIFY", scope_root=isolated_root
        )
        executable = _compile_worker(worker_directory)
        model_file = readable / "controlled-model.bin"
        model_file.write_text("controlled-model-bytes", encoding="utf-8")
        bait = denied / "bait.txt"
        bait.write_text("bait-secret", encoding="utf-8")
        output_file = writable / "worker-output.txt"
        with pytest.raises(AppContainerError, match="APPCONTAINER_PATH_OUTSIDE_SCOPE"):
            grant_appcontainer_access(
                profile, _PROJECT_ROOT, access="READ_EXECUTE", scope_root=isolated_root
            )

        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(2)

        baseline = socket.create_connection(listener.getsockname(), timeout=2)
        baseline_peer, _baseline_address = listener.accept()
        baseline.close()
        baseline_peer.close()
        assert bait.read_text(encoding="utf-8") == "bait-secret"
        bait.write_text("bait-secret", encoding="utf-8")

        def observe_connection() -> None:
            try:
                connection, _address = listener.accept()
            except (OSError, TimeoutError, socket.timeout):
                return
            else:
                accepted.set()
                connection.close()

        observer = threading.Thread(target=observe_connection, daemon=True)
        observer.start()
        result = run_appcontainer(
            profile,
            executable,
            (
                str(model_file), str(output_file), str(bait),
                str(listener.getsockname()[1]),
            ),
            cwd=writable,
            environment=_minimal_environment(writable),
            input_bytes=b'{"request_id":"probe-1","text":"ping"}\n',
            timeout_seconds=8,
        )
        observer.join(timeout=3)
        assert result.stdout, (
            result.process_id, result.exit_code, result.timed_out,
            result.stderr.decode("utf-8", errors="replace"),
        )
        evidence = json.loads(result.stdout.decode("utf-8").strip())

        assert result.exit_code == 0
        assert result.timed_out is False
        assert result.termination_confirmed is True
        assert _process_is_running(result.process_id) is False
        assert result.capabilities == ()
        assert result.configured_inherited_handle_count == 3
        assert {
            key: value for key, value in evidence.items()
            if key != "network_error"
        } == {
            "request_valid": True,
            "is_appcontainer": True,
            "allowed_read": True,
            "work_write": True,
            "denied_read_blocked": True,
            "denied_write_blocked": True,
            "network_connected": False,
        }
        assert accepted.is_set() is False
        assert output_file.read_text(encoding="utf-8") == "worker-output"
        assert bait.read_text(encoding="utf-8") == "bait-secret"
        # This host returns WSAETIMEDOUT (10060) for the WFP loopback drop.
        # The no-accept observation is real, but this test alone does not prove
        # that the AppContainer policy, rather than another filter, caused it.
        assert evidence["network_error"] in {10013, 10060}
    finally:
        if listener is not None:
            listener.close()
        delete_appcontainer_profile(profile)


def test_profile_identity_namespace_and_scope_are_closed(isolated_root):
    profile_name = "AstraQuant.Next.Test." + uuid.uuid4().hex[:20]
    profile = create_appcontainer_profile(profile_name, scope_root=isolated_root)
    target = isolated_root / "target"
    target.mkdir()
    try:
        forged = replace(profile, sid="S-1-1-0")
        with pytest.raises(AppContainerError, match="APPCONTAINER_PROFILE_NOT_ISSUED"):
            grant_appcontainer_access(
                forged, target, access="MODIFY", scope_root=isolated_root
            )
        with pytest.raises(AppContainerError, match="APPCONTAINER_PROFILE_NOT_ISSUED"):
            delete_appcontainer_profile(forged)
        with pytest.raises(AppContainerError, match="APPCONTAINER_PROFILE_ALREADY_EXISTS"):
            create_appcontainer_profile(profile_name, scope_root=isolated_root)
        with pytest.raises(AppContainerError, match="APPCONTAINER_SCOPE_INVALID"):
            create_appcontainer_profile(
                "AstraQuant.Next.Test." + uuid.uuid4().hex[:20],
                scope_root=target,
            )
        linked_source = isolated_root / "linked-source.txt"
        linked_alias = isolated_root / "linked-alias.txt"
        linked_source.write_text("synthetic-bait", encoding="utf-8")
        os.link(linked_source, linked_alias)
        with pytest.raises(AppContainerError, match="APPCONTAINER_ACL_DIRECTORY_REQUIRED"):
            grant_appcontainer_access(
                profile, linked_alias, access="MODIFY", scope_root=isolated_root
            )
        nonempty = isolated_root / "nonempty"
        nonempty.mkdir()
        (nonempty / "existing.txt").write_text("synthetic", encoding="utf-8")
        with pytest.raises(AppContainerError, match="APPCONTAINER_ACL_DIRECTORY_NOT_EMPTY"):
            grant_appcontainer_access(
                profile, nonempty, access="MODIFY", scope_root=isolated_root
            )
    finally:
        delete_appcontainer_profile(profile)


def test_acl_is_applied_to_open_directory_handle_across_rename(isolated_root, monkeypatch):
    worker_directory = isolated_root / "worker"
    target = isolated_root / "target"
    moved = isolated_root / "target-moved"
    worker_directory.mkdir()
    target.mkdir()
    profile = create_appcontainer_profile(
        "AstraQuant.Next.Test." + uuid.uuid4().hex[:20],
        scope_root=isolated_root,
    )
    try:
        grant_appcontainer_access(
            profile, worker_directory, access="READ_EXECUTE", scope_root=isolated_root
        )
        executable = _compile_worker(worker_directory)
        original = appcontainer._set_directory_dacl

        def rename_then_apply(handle, sid, access):
            target.rename(moved)
            original(handle, sid, access)

        monkeypatch.setattr(appcontainer, "_set_directory_dacl", rename_then_apply)
        grant_appcontainer_access(
            profile, target, access="MODIFY", scope_root=isolated_root
        )
        assert not target.exists() and moved.is_dir()
        result = run_appcontainer(
            profile,
            executable,
            ("cwdwrite",),
            cwd=moved,
            environment=_minimal_environment(moved),
            input_bytes=b"",
            timeout_seconds=3,
        )
        assert result.exit_code == 0
        assert result.termination_confirmed is True
        assert _process_is_running(result.process_id) is False
        assert (moved / "rename-proof.txt").read_text(encoding="utf-8") == "worker-output"
    finally:
        delete_appcontainer_profile(profile)


def test_timeout_terminates_job_and_confirms_worker_exit(isolated_root):
    worker_directory = isolated_root / "worker"
    writable = isolated_root / "writable"
    worker_directory.mkdir()
    writable.mkdir()
    profile_name = "AstraQuant.Next.Test." + uuid.uuid4().hex[:20]
    profile = create_appcontainer_profile(profile_name, scope_root=isolated_root)
    try:
        grant_appcontainer_access(
            profile, worker_directory, access="READ_EXECUTE", scope_root=isolated_root
        )
        grant_appcontainer_access(
            profile, writable, access="MODIFY", scope_root=isolated_root
        )
        executable = _compile_worker(worker_directory)
        result = run_appcontainer(
            profile,
            executable,
            ("sleep",),
            cwd=writable,
            environment=_minimal_environment(writable),
            input_bytes=b"",
            timeout_seconds=0.2,
        )
        assert result.timed_out is True
        assert result.exit_code == 124
        assert result.termination_confirmed is True
        assert _process_is_running(result.process_id) is False
    finally:
        delete_appcontainer_profile(profile)


@pytest.mark.parametrize(
    ("mode", "input_size", "max_output_bytes", "expected_code"),
    (
        pytest.param("noread", 1024 * 1024, 64 * 1024, None, id="blocked-stdin"),
        pytest.param(
            "largeout", 0, 4096, "APPCONTAINER_OUTPUT_LIMIT_EXCEEDED",
            id="bounded-stdout",
        ),
    ),
)
def test_blocked_pipe_directions_are_bounded_and_worker_is_terminated(
    isolated_root, mode, input_size, max_output_bytes, expected_code,
):
    worker_directory = isolated_root / "worker"
    writable = isolated_root / "writable"
    worker_directory.mkdir()
    writable.mkdir()
    profile_name = "AstraQuant.Next.Test." + uuid.uuid4().hex[:20]
    profile = create_appcontainer_profile(profile_name, scope_root=isolated_root)
    input_bytes = b"X" * input_size
    try:
        grant_appcontainer_access(
            profile, worker_directory, access="READ_EXECUTE", scope_root=isolated_root
        )
        grant_appcontainer_access(
            profile, writable, access="MODIFY", scope_root=isolated_root
        )
        executable = _compile_worker(worker_directory)
        if expected_code is None:
            result = run_appcontainer(
                profile,
                executable,
                (mode,),
                cwd=writable,
                environment=_minimal_environment(writable),
                input_bytes=input_bytes,
                timeout_seconds=0.2,
                max_output_bytes=max_output_bytes,
            )
            assert result.timed_out is True
            assert result.termination_confirmed is True
            assert _process_is_running(result.process_id) is False
        else:
            with pytest.raises(AppContainerError) as failure:
                run_appcontainer(
                    profile,
                    executable,
                    (mode,),
                    cwd=writable,
                    environment=_minimal_environment(writable),
                    input_bytes=input_bytes,
                    timeout_seconds=2,
                    max_output_bytes=max_output_bytes,
                )
            assert failure.value.code == expected_code
            assert failure.value.termination_confirmed is True
            assert failure.value.process_id is not None
            assert _process_is_running(failure.value.process_id) is False
    finally:
        delete_appcontainer_profile(profile)
