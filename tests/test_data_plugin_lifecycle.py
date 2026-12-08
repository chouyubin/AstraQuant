from __future__ import annotations

import hashlib
import io
import json
import os
import socket
import subprocess
import threading
import zipfile
from pathlib import Path
from typing import Any

import pytest

from aq_next import windows_plugin_isolation
from aq_next.data import plugin_manager
from aq_next.data.plugin_manager import PluginManager, PluginManagerError
from aq_next.data.plugin_manifest import PluginManifestError, validate_package_archive
from aq_next.windows_plugin_isolation import WindowsPluginIsolation


def _archive(
    directory: Path,
    version: str,
    *,
    source: bytes | None = None,
    capabilities: list[str] | None = None,
    license_value: str = "MIT",
    dependencies: list[dict[str, str]] | None = None,
    extra_files: dict[str, bytes] | None = None,
    manifest_changes: dict[str, Any] | None = None,
    archive_name: str | None = None,
) -> Path:
    payload: dict[str, bytes] = {
        "reader.py": source or b"def read(request):\n    return {'symbol': request['parameters'].get('symbol')}\n"
    }
    payload.update(extra_files or {})
    manifest = {
        "schema_version": 1,
        "plugin_id": "fixture.reader",
        "version": version,
        "license": license_value,
        "entrypoint": "reader:read",
        "capabilities": capabilities if capabilities is not None else ["data.read"],
        "dependencies": dependencies if dependencies is not None else [],
        "files": {name: hashlib.sha256(data).hexdigest() for name, data in payload.items()},
    }
    if manifest_changes:
        manifest.update(manifest_changes)
    path = directory / (archive_name or f"fixture-reader-{version}.zip")
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("plugin.json", json.dumps(manifest, separators=(",", ":")))
        for name, data in payload.items():
            archive.writestr(name, data)
    return path


def _wheel_bytes(*, name: str = "sampledep", version: str = "1.0.0") -> bytes:
    stream = io.BytesIO()
    dist_info = f"{name}-{version}.dist-info"
    with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as wheel:
        wheel.writestr("sampledep.py", "VALUE = 1\n")
        wheel.writestr(f"{dist_info}/METADATA", f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n")
        wheel.writestr(f"{dist_info}/WHEEL", "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
    return stream.getvalue()


class _FakeIsolation:
    def __init__(self, response: bytes | Exception) -> None:
        self.response = response
        self.kwargs: dict[str, Any] | None = None

    def run_readonly(self, **kwargs: Any) -> bytes:
        self.kwargs = kwargs
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


def test_install_inspect_and_explicitly_disabled_read_path_is_unsupported_without_import(tmp_path: Path) -> None:
    archive = _archive(
        tmp_path,
        "1.0.0",
        source=(
            "from pathlib import Path\n"
            f"Path({str(tmp_path / 'imported.txt')!r}).write_text('imported')\n"
            "def read(request): return {'ok': True}\n"
        ).encode(),
    )
    manager = PluginManager(tmp_path / "plugin-root", isolation=None)

    record = manager.install(archive)

    assert record["plugin_id"] == "fixture.reader"
    assert record["active_version"] == "1.0.0"
    assert manager.inspect("fixture.reader")["installed_versions"][0]["version"] == "1.0.0"
    assert manager.run_readonly("fixture.reader", {"parameters": {"symbol": "600000.SH"}}) == {
        "state": "unsupported",
        "error_code": "OS_ISOLATION_UNAVAILABLE",
    }
    assert not (tmp_path / "imported.txt").exists()


def test_manager_selects_native_adapter_by_default_on_windows(tmp_path: Path) -> None:
    manager = PluginManager(tmp_path / "plugin-root")

    if os.name == "nt":
        assert isinstance(manager.isolation, WindowsPluginIsolation)
        assert manager.isolation.available is True
        assert manager.isolation.status == "windows-appcontainer-configured"
    else:
        assert manager.isolation is None


def test_injected_native_error_is_returned_and_package_remains_active(tmp_path: Path) -> None:
    native_error = {
        "state": "error",
        "error_code": "APPCONTAINER_PROFILE_CREATE_FAILED",
        "detail": "CreateAppContainerProfile returned HRESULT 0x80070005",
    }
    manager = PluginManager(
        tmp_path / "plugin-root",
        isolation=_FakeIsolation(json.dumps(native_error).encode("utf-8")),
    )
    manager.install(_archive(tmp_path, "1.0.0"))
    package_path = tmp_path / "plugin-root" / "packages" / "fixture.reader" / "versions" / "1.0.0"
    original_package = (package_path / "reader.py").read_bytes()

    result = manager.run_readonly("fixture.reader", {"parameters": {"symbol": "600000.SH"}})

    assert result == native_error
    assert manager.inspect("fixture.reader")["active_version"] == "1.0.0"
    assert (package_path / "reader.py").read_bytes() == original_package


def test_injected_timeout_returns_stable_error_and_keeps_package(tmp_path: Path) -> None:
    manager = PluginManager(
        tmp_path / "plugin-root",
        isolation=_FakeIsolation(TimeoutError("simulated isolated boundary timeout")),
    )
    manager.install(_archive(tmp_path, "1.0.0"))

    result = manager.run_readonly("fixture.reader", {"parameters": {"symbol": "600000.SH"}})

    assert result == {"state": "error", "error_code": "WORKER_TIMEOUT"}
    assert manager.inspect("fixture.reader")["active_version"] == "1.0.0"


@pytest.mark.skipif(os.name != "nt", reason="Windows supervisor adapter simulation only")
def test_injected_supervisor_timeout_reports_cleanup_unconfirmed_without_plugin_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _TimedOutSupervisor:
        def __init__(self, command: list[str], **_kwargs: Any) -> None:
            self.command = command
            self.communicate_calls = 0
            self.killed = False
            self.returncode = 9

        def communicate(self, *_args: Any, **_kwargs: Any) -> tuple[bytes, bytes]:
            self.communicate_calls += 1
            if self.communicate_calls == 1:
                raise subprocess.TimeoutExpired(self.command, timeout=1)
            return b"", b""

        def kill(self) -> None:
            self.killed = True

        def poll(self) -> int:
            return self.returncode

    created: list[_TimedOutSupervisor] = []

    def start_supervisor(command: list[str], **kwargs: Any) -> _TimedOutSupervisor:
        process = _TimedOutSupervisor(command, **kwargs)
        created.append(process)
        return process

    monkeypatch.setattr(windows_plugin_isolation.subprocess, "Popen", start_supervisor)
    adapter = WindowsPluginIsolation(tmp_path / "sandbox")
    response = adapter.run_readonly(
        worker_path=windows_plugin_isolation._WORKER_SOURCE,
        plugin_root=tmp_path / "unused-plugin-root",
        envelope=b"{}",
        timeout_seconds=1.0,
        max_output_bytes=1024,
    )

    assert json.loads(response.decode("utf-8")) == {
        "state": "error",
        "error_code": "SUPERVISOR_TIMEOUT",
        "detail": "trusted supervisor exceeded its staging and worker budget; worker/profile/scope cleanup is unconfirmed",
    }
    assert len(created) == 1
    assert created[0].killed is True
    assert created[0].communicate_calls == 2
    assert created[0].command[-1] == "--d5-supervisor"
    assert "plugin_worker.py" not in created[0].command
    assert adapter.last_evidence["worker_profile_scope_cleanup"].startswith("unconfirmed")
    assert list((tmp_path / "sandbox").glob("run-*")) == []


@pytest.mark.skipif(os.name != "nt", reason="Windows AppContainer integration only")
def test_windows_appcontainer_boundary_runs_harmless_plugin_fixture(tmp_path: Path) -> None:
    outside_secret = tmp_path / "outside-secret.txt"
    outside_secret.write_text("must remain outside AppContainer scope", encoding="utf-8")
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(2.0)
    accepted: list[bool] = []

    def observe_listener() -> None:
        try:
            connection, _address = listener.accept()
        except (OSError, TimeoutError, socket.timeout):
            return
        accepted.append(True)
        connection.close()

    observer = threading.Thread(target=observe_listener, daemon=True)
    observer.start()
    source = r'''import ctypes
from ctypes import wintypes
import socket
import subprocess
import sys
from pathlib import Path

def _token_facts():
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    token = wintypes.HANDLE()
    current = kernel32.GetCurrentProcess
    current.restype = wintypes.HANDLE
    open_token = advapi32.OpenProcessToken
    open_token.argtypes = (wintypes.HANDLE, wintypes.DWORD, ctypes.POINTER(wintypes.HANDLE))
    open_token.restype = wintypes.BOOL
    get_info = advapi32.GetTokenInformation
    get_info.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD))
    get_info.restype = wintypes.BOOL
    close = kernel32.CloseHandle
    close.argtypes = (wintypes.HANDLE,)
    close.restype = wintypes.BOOL
    if not open_token(current(), 0x0008, ctypes.byref(token)):
        return False, -1
    try:
        value = wintypes.DWORD()
        returned = wintypes.DWORD()
        is_container = bool(get_info(token, 29, ctypes.byref(value), ctypes.sizeof(value), ctypes.byref(returned)) and value.value)
        needed = wintypes.DWORD()
        get_info(token, 30, None, 0, ctypes.byref(needed))
        if not needed.value:
            return is_container, -1
        buffer = ctypes.create_string_buffer(needed.value)
        if not get_info(token, 30, buffer, needed.value, ctypes.byref(returned)):
            return is_container, -1
        class _SID_AND_ATTRIBUTES(ctypes.Structure):
            _fields_ = (("Sid", ctypes.c_void_p), ("Attributes", wintypes.DWORD))
        class _TOKEN_GROUPS(ctypes.Structure):
            _fields_ = (("GroupCount", wintypes.DWORD), ("Groups", _SID_AND_ATTRIBUTES * 1))
        count = ctypes.cast(buffer, ctypes.POINTER(_TOKEN_GROUPS)).contents.GroupCount
        return is_container, int(count)
    finally:
        close(token)

def _blocked_read(path):
    try:
        Path(path).read_text(encoding="utf-8")
        return False
    except OSError:
        return True

def _blocked_write(path):
    try:
        Path(path).write_text("unexpected", encoding="utf-8")
        return False
    except OSError:
        return True

def read(request):
    params = request["parameters"]
    is_container, capability_count = _token_facts()
    try:
        with socket.create_connection(("127.0.0.1", params["port"]), timeout=1.0):
            network_connected = True
    except OSError:
        network_connected = False
    try:
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"], close_fds=True,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 creationflags=0x08000000)
    except OSError:
        process_creation_blocked = True
    else:
        process_creation_blocked = False
        child.terminate()
        child.wait(timeout=2)
    try:
        allocation = bytearray(512 * 1024 * 1024)
        memory_limit_enforced = False
        del allocation
    except MemoryError:
        memory_limit_enforced = True
    scratch = Path.cwd().parent / "tmp" / "worker-output.txt"
    scratch.write_text("isolated-write", encoding="utf-8")
    return {
        "fixture_read": (Path(__file__).with_name("fixture-data.txt").read_text(encoding="utf-8") == "allowed-plugin-data"),
        "denied_read_blocked": _blocked_read(params["denied_path"]),
        "package_write_blocked": _blocked_write(Path(__file__).with_name("plugin-write.txt")),
        "tmp_write_succeeded": scratch.read_text(encoding="utf-8") == "isolated-write",
        "is_appcontainer": is_container,
        "capability_count": capability_count,
        "network_connected": network_connected,
        "process_creation_blocked": process_creation_blocked,
        "memory_limit_enforced": memory_limit_enforced,
    }
'''
    archive = _archive(
        tmp_path,
        "1.0.0",
        source=source.encode("utf-8"),
        extra_files={"fixture-data.txt": b"allowed-plugin-data"},
    )
    manager = PluginManager(
        tmp_path / "plugin-root",
        operation_timeout_seconds=30.0,
    )
    isolation = manager.isolation
    assert isinstance(isolation, WindowsPluginIsolation)
    manager.install(archive)
    try:
        result = manager.run_readonly(
            "fixture.reader",
            {"parameters": {"denied_path": str(outside_secret), "port": listener.getsockname()[1]}},
        )
    finally:
        listener.close()
        observer.join(timeout=3.0)

    if result["state"] != "ok":
        pytest.fail(
            f"native boundary returned {result.get('error_code')}: {result.get('detail')}; "
            f"evidence={json.dumps(isolation.last_evidence, ensure_ascii=False, sort_keys=True)}"
        )
    assert result["result"] == {
        "fixture_read": True,
        "denied_read_blocked": True,
        "package_write_blocked": True,
        "tmp_write_succeeded": True,
        "is_appcontainer": True,
        "capability_count": 0,
        "network_connected": False,
        "process_creation_blocked": True,
        "memory_limit_enforced": True,
    }
    assert accepted == []
    assert outside_secret.read_text(encoding="utf-8") == "must remain outside AppContainer scope"
    assert isolation.last_evidence["termination_confirmed"] is True
    assert isolation.last_evidence["configured_inherited_handle_count"] == 3
    assert isolation.last_evidence["capabilities"] == []
    assert isolation.last_evidence["profile_deleted"] is True
    assert isolation.last_evidence["scope_removed"] is True
    assert not Path(isolation.last_evidence["staged_scope"]).exists()


def test_install_failure_cleans_only_its_empty_package_directories(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = PluginManager(tmp_path / "plugin-root", isolation=None)
    archive = _archive(tmp_path, "1.0.0")

    def fail_extract(_validated: Any, _destination: Path) -> None:
        raise PluginManifestError("fixture extraction failure")

    monkeypatch.setattr(plugin_manager, "extract_validated_archive", fail_extract)
    with pytest.raises(PluginManagerError, match="fixture extraction failure"):
        manager.install(archive)
    monkeypatch.undo()
    assert not (tmp_path / "plugin-root" / "packages" / "fixture.reader").exists()

    assert manager.install(archive)["active_version"] == "1.0.0"


def test_injected_isolation_receives_bounded_verified_worker_envelope(tmp_path: Path) -> None:
    archive = _archive(tmp_path, "1.0.0")
    isolation = _FakeIsolation(b'{"state":"ok","result":{"rows":1}}')
    manager = PluginManager(tmp_path / "plugin-root", isolation=isolation)
    manager.install(archive)

    result = manager.run_readonly("fixture.reader", {"parameters": {"symbol": "600000.SH"}, "request_id": "r1"})

    assert result == {"state": "ok", "result": {"rows": 1}}
    assert isolation.kwargs is not None
    assert isolation.kwargs["timeout_seconds"] == 10.0
    envelope = json.loads(isolation.kwargs["envelope"].decode("utf-8"))
    assert envelope["request"] == {
        "operation": "read",
        "parameters": {"symbol": "600000.SH"},
        "request_id": "r1",
    }
    assert envelope["manifest"]["files"]["reader.py"]


def test_upgrade_failure_keeps_active_version_and_cleans_attempt_stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = PluginManager(tmp_path / "plugin-root", isolation=None)
    manager.install(_archive(tmp_path, "1.0.0"))
    failed_archive = _archive(tmp_path, "2.0.0")

    def fail_extract(_validated: Any, _destination: Path) -> None:
        raise PluginManifestError("fixture extraction failure")

    monkeypatch.setattr(plugin_manager, "extract_validated_archive", fail_extract)
    with pytest.raises(PluginManagerError, match="fixture extraction failure"):
        manager.upgrade(failed_archive)

    record = manager.inspect("fixture.reader")
    assert record["active_version"] == "1.0.0"
    assert [item["version"] for item in record["installed_versions"]] == ["1.0.0"]
    assert list((tmp_path / "plugin-root" / "staging").iterdir()) == []


def test_upgrade_metadata_commit_failure_keeps_old_pointer_and_removes_new_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = PluginManager(tmp_path / "plugin-root", isolation=None)
    manager.install(_archive(tmp_path, "1.0.0"))

    def fail_commit(_state: Any) -> None:
        raise PluginManagerError("fixture state commit failure")

    monkeypatch.setattr(manager, "_write_state", fail_commit)
    with pytest.raises(PluginManagerError, match="fixture state commit failure"):
        manager.upgrade(_archive(tmp_path, "2.0.0"))
    monkeypatch.undo()

    record = manager.inspect("fixture.reader")
    assert record["active_version"] == "1.0.0"
    assert [item["version"] for item in record["installed_versions"]] == ["1.0.0"]
    assert not (tmp_path / "plugin-root" / "packages" / "fixture.reader" / "versions" / "2.0.0").exists()


def test_upgrade_switch_rollback_and_uninstall_preserve_unrelated_root_files(tmp_path: Path) -> None:
    plugin_root = tmp_path / "plugin-root"
    plugin_root.mkdir()
    sentinel = plugin_root / "unrelated.txt"
    sentinel.write_text("keep", encoding="utf-8")
    manager = PluginManager(plugin_root, isolation=None)
    manager.install(_archive(tmp_path, "1.0.0"))

    upgraded = manager.upgrade(_archive(tmp_path, "2.0.0"))
    assert upgraded["active_version"] == "2.0.0"
    rolled_back = manager.rollback("fixture.reader")
    assert rolled_back["active_version"] == "1.0.0"
    switched_again = manager.rollback("fixture.reader", "2.0.0")
    assert switched_again["active_version"] == "2.0.0"

    result = manager.uninstall("fixture.reader")
    assert result["uninstalled"] is True
    assert result["removed_versions"] == ["1.0.0", "2.0.0"]
    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert manager.inspect() == []


def test_uninstall_one_retained_version_requires_verified_non_active_version(tmp_path: Path) -> None:
    manager = PluginManager(tmp_path / "plugin-root", isolation=None)
    manager.install(_archive(tmp_path, "1.0.0"))
    manager.upgrade(_archive(tmp_path, "2.0.0"))

    with pytest.raises(PluginManagerError, match="rollback to another version"):
        manager.uninstall("fixture.reader", "2.0.0")
    result = manager.uninstall("fixture.reader", "1.0.0")
    assert result["removed_versions"] == ["1.0.0"]
    assert manager.inspect("fixture.reader")["active_version"] == "2.0.0"


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"license": ""}, "license"),
        ({"capabilities": ["data.read", "orders.write"]}, "capabilities"),
        ({"files": {"reader.py": "0" * 64}}, "SHA-256"),
    ],
)
def test_archive_rejects_invalid_license_capability_and_hash(
    tmp_path: Path, changes: dict[str, Any], expected: str
) -> None:
    archive = _archive(tmp_path, "1.0.0", manifest_changes=changes)
    with pytest.raises(PluginManifestError, match=expected):
        validate_package_archive(archive)


def test_archive_rejects_path_escape_and_mismatched_dependency_pin(tmp_path: Path) -> None:
    escape_archive = tmp_path / "escape.zip"
    manifest = {
        "schema_version": 1,
        "plugin_id": "fixture.reader",
        "version": "1.0.0",
        "license": "MIT",
        "entrypoint": "reader:read",
        "capabilities": ["data.read"],
        "dependencies": [],
        "files": {"reader.py": hashlib.sha256(b"def read(request): return {}\n").hexdigest()},
    }
    with zipfile.ZipFile(escape_archive, "w") as archive:
        archive.writestr("plugin.json", json.dumps(manifest))
        archive.writestr("reader.py", b"def read(request): return {}\n")
        archive.writestr("../escape.txt", b"no")
    with pytest.raises(PluginManifestError, match="escapes"):
        validate_package_archive(escape_archive)

    wheel = _wheel_bytes(name="sampledep", version="1.0.0")
    wheel_path = "wheels/sampledep-1.0.0-py3-none-any.whl"
    archive = _archive(
        tmp_path,
        "1.0.0",
        extra_files={wheel_path: wheel},
        dependencies=[{"name": "sampledep", "version": "2.0.0", "wheel": wheel_path}],
        archive_name="bad-pin.zip",
    )
    with pytest.raises(PluginManifestError, match="exact dependency pin"):
        validate_package_archive(archive)


def test_archive_accepts_one_exact_pure_python_wheel_pin(tmp_path: Path) -> None:
    wheel = _wheel_bytes(name="sampledep", version="1.0.0")
    wheel_path = "wheels/sampledep-1.0.0-py3-none-any.whl"
    archive = _archive(
        tmp_path,
        "1.0.0",
        extra_files={wheel_path: wheel},
        dependencies=[{"name": "sampledep", "version": "1.0.0", "wheel": wheel_path}],
    )

    validated = validate_package_archive(archive)

    assert validated.manifest.dependencies[0].name == "sampledep"
    assert validated.manifest.dependencies[0].version == "1.0.0"


def test_unavailable_network_capability_is_not_sent_to_isolation(tmp_path: Path) -> None:
    archive = _archive(tmp_path, "1.0.0", capabilities=["data.read", "network.http.get"])
    isolation = _FakeIsolation(b'{"state":"ok","result":{}}')
    manager = PluginManager(tmp_path / "plugin-root", isolation=isolation)
    manager.install(archive)

    result = manager.run_readonly("fixture.reader", {"parameters": {}})

    assert result == {"state": "unsupported", "error_code": "NETWORK_CAPABILITY_UNAVAILABLE"}
    assert isolation.kwargs is None


def test_sensitive_read_parameters_are_rejected_before_isolation(tmp_path: Path) -> None:
    isolation = _FakeIsolation(b'{"state":"ok","result":{}}')
    manager = PluginManager(tmp_path / "plugin-root", isolation=isolation)
    manager.install(_archive(tmp_path, "1.0.0"))

    with pytest.raises(PluginManagerError, match="credential"):
        manager.run_readonly("fixture.reader", {"parameters": {"account_id": "hidden"}})
    assert isolation.kwargs is None

    with pytest.raises(PluginManagerError, match="keys must be strings"):
        manager.run_readonly("fixture.reader", {"parameters": {1: "not-json"}})
    assert isolation.kwargs is None

    cyclic: dict[str, Any] = {}
    cyclic["self"] = cyclic
    with pytest.raises(PluginManagerError, match="cyclic"):
        manager.run_readonly("fixture.reader", {"parameters": cyclic})
    assert isolation.kwargs is None

