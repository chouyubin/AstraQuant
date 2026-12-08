"""Prove the delivered binary serves the corrected data page.

The manual import form was removed from src/aq_next/static/data.html and
data.js.  A source-level test proves the files on disk are clean; this proves the
frozen copies inside the shipped executable are the clean ones -- the only thing
the user actually runs.  A source checkout that runs does not mean the packaged
artifact runs, which this repository has already been bitten by once.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from smoke_native_lifecycle import live_backends, terminate_pid  # noqa: E402

GONE = (
    "drop-zone", "snapshot-file", "import-capability", "sample-snapshot.json",
)
KEPT = (
    "capture-free-snapshot", "free-data-begin", "free-data-end", "snapshots",
    "import-file", "import-cutoff", "import-submit",
)


def main() -> int:
    exe = (ROOT / sys.argv[1]).resolve() if len(sys.argv) > 1 else None
    if exe is None or not exe.is_file():
        raise SystemExit("usage: verify_shipped_data_page.py <path-to-exe>")

    # A fresh directory per run: the product takes a profile lease, and deleting a
    # previous one trips this repository's safe-delete guard.
    data_dir = ROOT / "build" / f"shipped-page-probe-{int(time.time())}"
    data_dir.mkdir(parents=True, exist_ok=False)

    # Ownership is established by backend identity, not by port novelty: a
    # one-file EXE's bootloader forks a child that owns the socket, and
    # terminating only the bootloader orphans that child.  A leaked backend
    # keeps its profile lease and its port, so it is reaped explicitly below.
    before = live_backends()
    process = subprocess.Popen(
        [str(exe)], cwd=str(exe.parent),
        env={**os.environ, "AQ_NEXT_DATA_DIR": str(data_dir)},
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    findings: dict[str, object] = {}
    owner_pid: int | None = None
    try:
        deadline = time.time() + 120
        while time.time() < deadline and owner_pid is None:
            if process.poll() is not None:
                raise SystemExit("the shipped binary exited before serving /health")
            time.sleep(1.0)
            for pid, candidate in live_backends().items():
                if pid not in before:
                    owner_pid, port = pid, candidate
                    break
        if owner_pid is None:
            raise SystemExit("the shipped binary never answered /health")
        findings["port"] = port
        findings["backend_owner_pid"] = owner_pid

        with urlopen(f"http://127.0.0.1:{port}/data.html", timeout=30) as response:
            html = response.read().decode("utf-8", "replace")
        findings["data_html_bytes"] = len(html)
        findings["absent"] = [token for token in GONE if token not in html]
        findings["leaked"] = [token for token in GONE if token in html]
        findings["present"] = [token for token in KEPT if token in html]

        with urlopen(f"http://127.0.0.1:{port}/js/pages/data.js", timeout=30) as response:
            script = response.read().decode("utf-8", "replace")
        findings["js_has_import_snapshot"] = "importSnapshot" in script
        findings["js_has_can_import"] = "canImportSnapshot" in script
        findings["js_has_capture"] = "captureFreeSnapshot" in script
    finally:
        # Kill the owning child first, then the bootloader, then wait for the
        # backend to actually leave loopback so no port or lease is left behind.
        if owner_pid is not None:
            terminate_pid(owner_pid)
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        deadline = time.time() + 15
        while time.time() < deadline and (owner_pid or 0) in live_backends():
            time.sleep(0.5)
        findings["backend_stopped"] = (owner_pid or 0) not in live_backends()

    print(json.dumps(findings, ensure_ascii=False, indent=2))
    ok = (
        not findings["leaked"]
        and len(findings["present"]) == len(KEPT)
        and findings["js_has_import_snapshot"]
        and findings["js_has_capture"]
        and findings.get("backend_stopped") is True
    )
    if not ok:
        print("SHIPPED_DATA_PAGE_CHECK_FAILED")
        return 1
    print("SHIPPED_DATA_PAGE_CLEAN")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
