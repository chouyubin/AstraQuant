"""Native launch smoke test for the built Windows artifact.

Launches the frozen EXE with an isolated data directory, then proves the real
native host came up: the process stays alive, it listens on a loopback port,
and ``/health`` answers.  Finally it asks the process to exit and reports the
observed exit code.

This deliberately does NOT accept "the EXE process exists" as evidence: the
prior delivery reported a window that never served ``/health``, which is why the
health probe is the pass condition here.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import urlopen


def loopback_listeners() -> list[tuple[int, int]]:
    """Return ``(port, pid)`` for every loopback TCP listener on this host.

    A PyInstaller one-file executable runs as a bootloader parent plus a child
    process that actually hosts the app, so matching only the launched PID misses
    the socket.  The caller therefore probes every loopback listener and
    identifies its own backend by the health payload.
    """
    try:
        out = subprocess.run(
            ["netstat", "-ano", "-p", "TCP"],
            capture_output=True, encoding="utf-8", errors="replace", check=False,
        ).stdout
    except OSError:
        return []
    found: list[tuple[int, int]] = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0].upper() != "TCP" or parts[3].upper() != "LISTENING":
            continue
        match = re.match(r"^(127\.0\.0\.1|\[::1\]|0\.0\.0\.0):(\d+)$", parts[1])
        if match and parts[4].isdigit():
            found.append((int(match.group(2)), int(parts[4])))
    return found


SERVICE_MARKER = "astraquant-next"


def request_backend_exit(port: int) -> dict:
    """Request the product's own host drain; never persist the local CSRF token."""
    from aq_next.paper_background_host import request_safe_host_exit

    base_url = f"http://127.0.0.1:{port}"
    with urlopen(base_url + "/workbench.js", timeout=5) as response:
        prefix = response.read(1024).split(b"\n", 1)[0].decode("utf-8")
    match = re.search(r'window\.__AQN_TOKEN=("[^"\r\n]*");', prefix)
    if match is None:
        return {"state": "UNAVAILABLE", "reason_code": "LOCAL_CSRF_UNAVAILABLE"}
    result = request_safe_host_exit(base_url, json.loads(match.group(1)))
    return {key: result.get(key) for key in ("state", "reason_code")}

# The six product pages plus the API and the research-team view module, all
# served by the native host itself.
NATIVE_PATHS = (
    "/",
    "/data.html",
    "/research.html",
    "/simulation.html",
    "/history.html",
    "/settings.html",
    "/js/pages/settings.js",
    "/design-system/components.css",
    "/js/team-view.js",
    "/js/pages/research.js",
    "/api/workbench",
    # Proves the shipped binary serves market data; this route answered 422 for
    # every symbol until the float64 volume noise was accepted.
    "/api/market-data?symbol=600000.SH&interval=1d&limit=20",
)


def probe_pages(port: int, timeout: float = 60.0, *, offline: bool = False) -> dict:
    """Fetch each path from the native host.

    The market-data route resolves a long history from a free upstream, so the
    timeout is generous; the page and JS routes answer immediately.
    """
    results: dict = {}
    paths = tuple(path for path in NATIVE_PATHS if not path.startswith("/api/market-data")) if offline else NATIVE_PATHS
    for path in paths:
        started = time.monotonic()
        try:
            with urlopen(f"http://127.0.0.1:{port}{path}", timeout=timeout) as response:
                body = response.read()
                item = {
                    "status": response.status,
                    "bytes": len(body),
                    "seconds": round(time.monotonic() - started, 2),
                }
                if path == "/settings.html":
                    item["provider_directory"] = b'data-source-directory-summary' in body
                elif path == "/js/pages/settings.js":
                    item["provider_card_renderer"] = b'data-source-card' in body
                elif path == "/design-system/components.css":
                    item["provider_card_styles"] = b'.data-source-card' in body
                results[path] = item
        except Exception as exc:  # noqa: BLE001 - report the failure, do not mask it
            results[path] = {
                "status": None,
                "error": f"{type(exc).__name__}: {str(exc)[:120]}",
                "seconds": round(time.monotonic() - started, 2),
            }
    return results


def probe_health(port: int, timeout: float = 1.0) -> dict | None:
    """Probe one loopback port, tolerating unrelated local services.

    Other software on this host may listen on loopback and answer with a
    non-HTTP protocol, so every failure mode is treated as "not our backend"
    and the caller identifies its own service by the health marker.
    """
    try:
        with urlopen(f"http://127.0.0.1:{port}/health", timeout=timeout) as response:
            body = response.read(200).decode("utf-8", errors="replace")
            status = response.status
    except Exception:  # noqa: BLE001 - any transport/protocol failure means "not us"
        return None
    if SERVICE_MARKER not in body:
        return None
    return {"port": port, "status": status, "body": body}


def live_backends() -> dict[int, int]:
    """Return health-serving Astra backends as ``{owner_pid: port}``."""
    found: dict[int, int] = {}
    for port, pid in loopback_listeners():
        if probe_health(port) is not None:
            found[pid] = port
    return found


def find_new_backend(baseline_pids: set[int], *, allowed_pids: set[int] | None = None) -> dict | None:
    """Find an Astra backend created after launch, ignoring existing services."""
    for port, pid in loopback_listeners():
        if pid in baseline_pids or (allowed_pids is not None and pid not in allowed_pids):
            continue
        found = probe_health(port)
        if found is not None:
            found["owner_pid"] = pid
            return found
    return None


def request_window_close(pid: int) -> bool:
    """Post WM_CLOSE to a visible native window owned by ``pid``."""
    if os.name != "nt":
        return False
    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    targets: list[int] = []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def callback(hwnd, _lparam):
        owner = wintypes.DWORD()
        user32.GetWindowThreadProcessId(hwnd, ctypes.byref(owner))
        if owner.value == pid and user32.IsWindowVisible(hwnd):
            targets.append(hwnd)
        return True

    user32.EnumWindows(callback, 0)
    for hwnd in targets:
        user32.PostMessageW(hwnd, 0x0010, 0, 0)
    return bool(targets)


def executable_process_pids(executable: Path) -> set[int]:
    """Return exact-path process IDs for this frozen app on Windows."""
    shell = shutil.which("powershell") or shutil.which("pwsh")
    if os.name != "nt" or shell is None:
        return set()
    environment = dict(os.environ)
    environment["AQN_SMOKE_EXE_PATH"] = str(executable.resolve())
    command = (
        "$wanted=[IO.Path]::GetFullPath($env:AQN_SMOKE_EXE_PATH); "
        "$ids=Get-CimInstance Win32_Process | Where-Object { $_.ExecutablePath -and "
        "[IO.Path]::GetFullPath($_.ExecutablePath) -ieq $wanted } | "
        "ForEach-Object { [int]$_.ProcessId }; ConvertTo-Json -InputObject @($ids) -Compress"
    )
    result = subprocess.run(
        [shell, "-NoProfile", "-Command", command],
        capture_output=True, encoding="utf-8", errors="replace", check=False,
        env=environment, timeout=10,
    )
    if result.returncode != 0:
        return set()
    try:
        value = json.loads(result.stdout)
    except json.JSONDecodeError:
        return set()
    if type(value) is int:
        return {value}
    if type(value) is list:
        return {item for item in value if type(item) is int}
    return set()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exe", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--timeout-seconds", type=float, default=120.0)
    parser.add_argument("--offline", action="store_true", help="Probe local pages and workbench only; skip provider-backed market data.")
    parser.add_argument("--safe-host-exit", action="store_true", help="Use the original HTTP host-exit protocol instead of a window-close request.")
    args = parser.parse_args()

    exe = args.exe.resolve(strict=True)
    data_dir = args.data_dir.resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    out = args.out or (data_dir / "native-smoke.json")

    environment = dict(os.environ)
    environment["AQ_NEXT_DATA_DIR"] = str(data_dir)
    environment.pop("PYTHONPATH", None)

    evidence: dict = {
        "exe": str(exe),
        "data_dir": str(data_dir),
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "probe_mode": "OFFLINE_LOCAL_ENDPOINTS" if args.offline else "INCLUDING_MARKET_DATA",
    }
    baseline = {pid: port for port, pid in loopback_listeners()}
    baseline_pids = set(baseline)
    evidence["preexisting_listeners"] = baseline
    baseline_executable_pids = executable_process_pids(exe)
    evidence["preexisting_executable_pids"] = sorted(baseline_executable_pids)
    process = subprocess.Popen([str(exe)], env=environment, cwd=str(exe.parent))
    evidence["pid"] = process.pid
    health = None
    backend_pid = None
    try:
        deadline = time.monotonic() + args.timeout_seconds
        while time.monotonic() < deadline:
            if process.poll() is not None:
                evidence["early_exit_code"] = process.returncode
                break
            health = find_new_backend(
                baseline_pids,
                allowed_pids=executable_process_pids(exe) - baseline_executable_pids,
            )
            if health is not None:
                backend_pid = health["owner_pid"]
            if health is not None:
                break
            time.sleep(0.5)
        evidence["observed_listening_ports"] = sorted({port for port, _pid in loopback_listeners()})
        evidence["health"] = health
        evidence["process_alive_before_exit"] = process.poll() is None
        if health is not None:
            evidence["pages"] = probe_pages(health["port"], offline=args.offline)
            evidence["status"] = (
                "PASS"
                if all(item["status"] == 200 for item in evidence["pages"].values())
                and evidence["pages"].get("/settings.html", {}).get("provider_directory") is True
                and evidence["pages"].get("/js/pages/settings.js", {}).get("provider_card_renderer") is True
                and evidence["pages"].get("/design-system/components.css", {}).get("provider_card_styles") is True
                else "PARTIAL"
            )
        else:
            evidence["status"] = "FAILED"
    finally:
        safe_exit = None
        if args.safe_host_exit and health is not None:
            try:
                safe_exit = request_backend_exit(health["port"])
            except Exception as exc:
                safe_exit = {"state": "UNAVAILABLE", "error_type": type(exc).__name__}
            evidence["safe_host_exit"] = safe_exit
        current_executable_pids = executable_process_pids(exe) - baseline_executable_pids
        close_requests = []
        if not args.safe_host_exit:
            for pid in sorted(current_executable_pids | ({backend_pid} if backend_pid is not None else set())):
                close_requests.append(request_window_close(pid))
        evidence["graceful_close_requested"] = (
            safe_exit is not None and safe_exit.get("state") in {"HTTP_DRAINING", "CLOSED"}
        ) if args.safe_host_exit else any(close_requests)
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            evidence["graceful_exit"] = False
        # The one-file bootloader can exit while a same-image WebView child is
        # still alive. Close and observe every newly created process from this
        # exact package path before falling back to a targeted process-tree stop.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            remaining = executable_process_pids(exe) - baseline_executable_pids
            if not remaining:
                break
            if not args.safe_host_exit:
                for pid in sorted(remaining):
                    request_window_close(pid)
            time.sleep(0.25)
        remaining = executable_process_pids(exe) - baseline_executable_pids
        if remaining:
            evidence["forced_cleanup_pids"] = sorted(remaining)
            for pid in sorted(remaining):
                subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, check=False)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        if health is not None:
            evidence["backend_still_serving_after_close"] = probe_health(health["port"]) is not None
        evidence["executable_processes_after_close"] = sorted(executable_process_pids(exe) - baseline_executable_pids)
        evidence["exit_code_after_close"] = process.returncode
        evidence["profile_dir_created"] = (data_dir / "profile").exists()
        if evidence.get("status") == "PASS" and (
            not evidence["graceful_close_requested"]
            or evidence.get("backend_still_serving_after_close") is not False
            or evidence["executable_processes_after_close"]
            or evidence.get("forced_cleanup_pids")
            or process.returncode != 0
        ):
            evidence["status"] = "PARTIAL"

    out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    return 0 if evidence.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
