"""Prove one-account lifecycle for a frozen Windows install.

Use the shipped host-exit protocol, not closing the window, which only hides
it to the tray. A forced stop is test cleanup and never a passing exit.
Run an installed QA build under a disposable Windows user for a clean test;
the QA runtime requires that user's fixed local data root.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

if __package__:
    from .smoke_native_launch import (
        find_new_backend, live_backends, loopback_listeners, probe_health, request_backend_exit,
    )
else:
    from smoke_native_launch import (
        find_new_backend, live_backends, loopback_listeners, probe_health, request_backend_exit,
    )


def resolve_data_dir(exe: Path, data_dir: Path, local_app_data: Path) -> Path:
    """Respect the packaged QA hook; never target the standard profile."""
    data_dir = data_dir.resolve()
    local_app_data = local_app_data.resolve()
    standard_root = local_app_data / "AstraQuant-Next"
    if data_dir.is_relative_to(standard_root):
        raise ValueError("LIFECYCLE_STANDARD_DATA_ROOT_REJECTED")
    manifest_path = exe.with_name("build-manifest.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig")) if manifest_path.is_file() else {}
    if not isinstance(manifest, dict):
        raise ValueError("LIFECYCLE_BUILD_MANIFEST_INVALID")
    is_qa = manifest.get("package_flavor") == "QA" or exe.parent == local_app_data / "Programs" / "QuantVista-QA"
    if is_qa and data_dir != local_app_data / "AstraQuant-Next-QA":
        raise ValueError("LIFECYCLE_QA_USE_CURRENT_WINDOWS_USERS_FIXED_QA_ROOT")
    return data_dir


def owned_executable_pids(process: subprocess.Popen, executable: Path) -> set[int]:
    """Find this launcher's same-image bootloader child, not other open instances."""
    if os.name != "nt":
        return set()
    shell = shutil.which("powershell") or shutil.which("pwsh")
    if shell is None:
        raise OSError("LIFECYCLE_POWERSHELL_UNAVAILABLE")
    environment = dict(os.environ)
    environment["AQN_SMOKE_EXE_PATH"] = str(executable)
    environment["AQN_SMOKE_OWNER_PID"] = str(process.pid)
    command = (
        "$wanted=[IO.Path]::GetFullPath($env:AQN_SMOKE_EXE_PATH); "
        "$root=[int]$env:AQN_SMOKE_OWNER_PID; "
        "$ids=Get-CimInstance Win32_Process | Where-Object { "
        "($_.ProcessId -eq $root -or $_.ParentProcessId -eq $root) -and "
        "$_.ExecutablePath -and [IO.Path]::GetFullPath($_.ExecutablePath) -ieq $wanted "
        "} | ForEach-Object { [int]$_.ProcessId }; ConvertTo-Json -InputObject @($ids) -Compress"
    )
    result = subprocess.run(
        [shell, "-NoProfile", "-Command", command], capture_output=True, encoding="utf-8",
        errors="replace", check=True, env=environment, timeout=10,
    )
    pids = json.loads(result.stdout)
    if not isinstance(pids, list):
        raise ValueError("LIFECYCLE_PROCESS_LIST_INVALID")
    return {pid for pid in pids if type(pid) is int and pid > 0}


def launch(exe: Path, data_dir: Path) -> subprocess.Popen:
    environment = dict(os.environ)
    environment["AQ_NEXT_DATA_DIR"] = str(data_dir)
    environment.pop("PYTHONPATH", None)
    return subprocess.Popen([str(exe)], env=environment, cwd=str(exe.parent))


def wait_for_new_backend(
    process: subprocess.Popen, exe: Path, before: set[int], timeout: float
) -> dict | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and process.poll() is None:
        health = find_new_backend(before, allowed_pids=owned_executable_pids(process, exe))
        if health is not None:
            return health
        time.sleep(0.5)
    return None


def terminate_pid(pid: int) -> None:
    subprocess.run(
        ["taskkill", "/PID", str(pid), "/T", "/F"],
        capture_output=True, encoding="utf-8", errors="replace", check=False,
    )


def prove_graceful_exit(process: subprocess.Popen, exe: Path, health: dict) -> dict:
    """Call the same host-exit protocol as the Paper menu, not the hide action."""
    port = health["port"]
    try:
        result = request_backend_exit(port)
    except (ValueError, OSError) as exc:
        result = {"state": "UNAVAILABLE", "reason_code": type(exc).__name__}
    exit_accepted = result.get("state") in {"HTTP_DRAINING", "CLOSED"}
    if exit_accepted:
        try:
            process.wait(timeout=35)
        except subprocess.TimeoutExpired:
            pass
    remaining = sorted(owned_executable_pids(process, exe))
    backend_still_serving = probe_health(port) is not None
    exit_code = process.poll()
    return {
        "safe_host_exit": result,
        "exit_code": exit_code,
        "backend_still_serving": backend_still_serving,
        "owned_executable_pids_remaining": remaining,
        "graceful_exit": exit_accepted and exit_code == 0 and not remaining and not backend_still_serving,
    }


def cleanup(process: subprocess.Popen, exe: Path) -> list[int]:
    """Force-stop only this launched test process tree, never as pass evidence."""
    if process.poll() is None:
        pids = [process.pid]
    else:
        pids = sorted(owned_executable_pids(process, exe))
    for pid in pids:
        terminate_pid(pid)
    if process.poll() is None:
        process.wait(timeout=10)
    return pids


def ledger_summary(data_dir: Path) -> dict | None:
    import sqlite3

    ledger = data_dir / "profile" / "paper.sqlite3"
    if not ledger.is_file():
        return None
    with sqlite3.connect(f"{ledger.resolve().as_uri()}?mode=ro", uri=True) as db:
        row = db.execute("SELECT body FROM state").fetchone()
    if row is None:
        return None
    state = json.loads(row[0])
    return {
        "account_id": state.get("account_id"),
        "origin": state.get("origin"),
        "cash": state.get("cash"),
        "version": state.get("version"),
        "orders": len(state.get("orders") or {}),
        "lots": len(state.get("lots") or []),
    }


def run_lifecycle(exe: Path, data_dir: Path, out: Path, *, timeout_seconds: float, second_instance_wait: float) -> int:
    evidence: dict = {"exe": str(exe), "data_dir": str(data_dir), "status": "FAILED"}
    baseline = {pid for _port, pid in loopback_listeners()}
    evidence["listeners_before_any_instance"] = sorted(baseline)
    processes: dict[str, subprocess.Popen] = {}
    try:
        first = processes["first"] = launch(exe, data_dir)
        health = wait_for_new_backend(first, exe, baseline, timeout_seconds)
        evidence["first_instance"] = {"bootloader_pid": first.pid, "health": health}
        if health is None:
            evidence["failed_phase"] = "FIRST_LAUNCH"
            return 1
        evidence["ledger_after_first"] = ledger_summary(data_dir)

        before_second = {pid for _port, pid in loopback_listeners()}
        second = processes["duplicate"] = launch(exe, data_dir)
        second_health = wait_for_new_backend(second, exe, before_second, second_instance_wait)
        evidence["second_instance_same_profile"] = {
            "bootloader_pid": second.pid,
            "served_own_backend": second_health is not None,
            "duplicate_owner_prevented": second_health is None,
        }

        evidence["first_instance"].update(prove_graceful_exit(first, exe, health))
        if not evidence["first_instance"]["graceful_exit"]:
            evidence["failed_phase"] = "SAFE_HOST_EXIT"
            return 1
        if second_health is not None:
            evidence["failed_phase"] = "DUPLICATE_OWNER"
            return 1

        before_third = {pid for _port, pid in loopback_listeners()}
        third = processes["restart"] = launch(exe, data_dir)
        third_health = wait_for_new_backend(third, exe, before_third, timeout_seconds)
        evidence["restart_same_account"] = {"bootloader_pid": third.pid, "health": third_health}
        if third_health is None:
            evidence["failed_phase"] = "COLD_RESTART"
            return 1
        evidence["ledger_after_restart"] = ledger_summary(data_dir)
        evidence["same_account_preserved"] = (
            evidence["ledger_after_first"] is not None
            and evidence["ledger_after_first"] == evidence["ledger_after_restart"]
        )
        evidence["restart_same_account"].update(prove_graceful_exit(third, exe, third_health))
        if not evidence["same_account_preserved"]:
            evidence["failed_phase"] = "LEDGER_PERSISTENCE"
        elif not evidence["restart_same_account"]["graceful_exit"]:
            evidence["failed_phase"] = "RESTART_SAFE_HOST_EXIT"
        else:
            evidence["status"] = "PASS"
    finally:
        forced: dict[str, list[int]] = {}
        for name, process in processes.items():
            try:
                pids = cleanup(process, exe)
                if pids:
                    forced[name] = pids
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                evidence.setdefault("cleanup_error", {})[name] = type(exc).__name__
        if forced:
            evidence["forced_cleanup_pids"] = forced
        if forced or evidence.get("cleanup_error"):
            evidence["status"] = "FAILED"
            evidence.setdefault("failed_phase", "CLEAN_EXIT_WITHOUT_FORCE")
        out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(evidence, ensure_ascii=False, indent=2))
    return 0 if evidence["status"] == "PASS" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exe", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--timeout-seconds", type=float, default=120.0)
    parser.add_argument("--second-instance-wait", type=float, default=30.0)
    args = parser.parse_args()

    if os.name != "nt" or not os.environ.get("LOCALAPPDATA"):
        parser.error("This smoke test requires Windows with LOCALAPPDATA.")
    try:
        exe = args.exe.resolve(strict=True)
        data_dir = resolve_data_dir(exe, args.data_dir, Path(os.environ["LOCALAPPDATA"]))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    data_dir.mkdir(parents=True, exist_ok=True)
    return run_lifecycle(
        exe, data_dir, args.out or (data_dir / "native-lifecycle.json"),
        timeout_seconds=args.timeout_seconds, second_instance_wait=args.second_instance_wait,
    )


if __name__ == "__main__":
    raise SystemExit(main())
