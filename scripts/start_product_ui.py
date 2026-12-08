"""Start the product six-page UI against one local profile.

Usage (from repo root, with PYTHONPATH=src):
  .venv/Scripts/python.exe scripts/start_product_ui.py --profile build/ui-dev-profile --port 8879

Prints READY and the UI URL after the server is listening. Stop with Ctrl+C
in the owning terminal, or end only the process that owns this port/profile.
Does not touch other profiles or the default 8765 desktop entry.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", required=True, help="Isolated profile directory")
    parser.add_argument("--port", type=int, default=8879)
    parser.add_argument("--host", default="127.0.0.1")
    args = parser.parse_args()

    root = Path(args.profile).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)

    from aq_next.desktop import DrainingHTTPServer
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_bootstrap

    try:
        lease = ProfileLease.acquire(root)
    except Exception as exc:
        print(f"PROFILE_UNAVAILABLE {root}: {exc}", file=sys.stderr)
        return 2

    bootstrap = None
    server = None
    try:
        bootstrap = create_bootstrap_application(root, lease)
        server = DrainingHTTPServer((args.host, args.port), handler_for_bootstrap(bootstrap))
        server.daemon_threads = False
        server.block_on_close = True
        print(f"READY http://{args.host}:{args.port}/ profile={root}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("SHUTDOWN keyboard", flush=True)
        return 0
    finally:
        if server is not None:
            server.server_close()
        if bootstrap is not None:
            bootstrap.close()
        lease.close()
        print("CLOSED", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
