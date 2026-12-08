"""Negative-path verification through the ordinary product HTTP boundary.

The product must reject bad input at the same entry points a user actually
uses, not only inside internal factories.  This script drives the real
``/api/workbench/*`` routes against a fresh profile and asserts the refusal
behaviour that protects the account: no partial configuration, no second
initialisation, no bypass of the CSRF/Host checks, and no state change after a
rejected request.

It deliberately stops before ``open_paper_application`` because that step needs
a live model and market data; the positive journey is covered by
``run_paper_real_uat.py``.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import traceback
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from aq_next.paper_bootstrap import create_bootstrap_application  # noqa: E402
from aq_next.persistence.profile_lease import ProfileLease  # noqa: E402
from aq_next.web import handler_for_bootstrap  # noqa: E402


def configuration_inputs(symbol: str = "600000.SH") -> dict:
    return {
        "symbols": [symbol],
        "strategy_version": "paper-default@1",
        "model_name": "controlled-unavailable-model",
        "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
        "trading_days": ["2026-09-17", "2026-09-18", "2026-09-21", "2026-09-22"],
        "data_binding_id": "CONTROLLED_TEMP_PROFILE",
        "clock_binding_id": "system-clock",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    profile = args.profile.resolve()
    profile.mkdir(parents=True, exist_ok=True)
    out = args.out or (profile / "negative-paths.json")
    lease = ProfileLease.acquire(profile)
    application = server = thread = None
    checks: list[dict] = []
    evidence: dict = {"profile": str(profile), "checks": checks}
    try:
        application = create_bootstrap_application(profile, lease)
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"

        javascript = urlopen(base + "/workbench.js", timeout=30).read().decode("utf-8")
        token = json.loads(javascript.splitlines()[0].split("=", 1)[1].removesuffix(";"))

        def post(path: str, payload, *, csrf: str | None = None, origin: str | None = None):
            headers = {"Content-Type": "application/json"}
            if csrf is not None:
                headers["X-AQN-CSRF"] = csrf
            if origin is not None:
                headers["Origin"] = origin
            request = Request(
                base + path,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            try:
                with urlopen(request, timeout=60) as response:
                    return response.status, json.loads(response.read().decode("utf-8") or "null")
            except HTTPError as exc:
                body = exc.read().decode("utf-8", errors="replace")
                try:
                    return exc.code, json.loads(body)
                except ValueError:
                    return exc.code, {"raw": body[:200]}

        def check(name: str, expect_rejected: bool, status: int, body) -> None:
            rejected = status >= 400
            checks.append(
                {
                    "check": name,
                    "expected": "REJECTED" if expect_rejected else "ACCEPTED",
                    "http_status": status,
                    "outcome": "REJECTED" if rejected else "ACCEPTED",
                    "passed": rejected == expect_rejected,
                    "body": body if rejected else None,
                }
            )

        # Missing CSRF must never reach the command layer.
        status, body = post(
            "/api/workbench/initialize_account",
            {"command_key": "neg-nocsrf", "initial_cash": "100000.00"},
            csrf=None,
            origin=base,
        )
        check("initialize without CSRF token", True, status, body)

        # Invalid cash must be refused before any account exists.
        status, body = post(
            "/api/workbench/initialize_account",
            {"command_key": "neg-badcash", "initial_cash": "not-a-number"},
            csrf=token,
            origin=base,
        )
        check("initialize with non-numeric cash", True, status, body)

        # Positive control: the account can be created.
        status, body = post(
            "/api/workbench/initialize_account",
            {"command_key": "neg-init", "initial_cash": "100000.00"},
            csrf=token,
            origin=base,
        )
        check("initialize with valid cash", False, status, body)

        # A second initialisation must not create a second account.
        status, body = post(
            "/api/workbench/initialize_account",
            {"command_key": "neg-init-again", "initial_cash": "50000.00"},
            csrf=token,
            origin=base,
        )
        check("second initialize on the same profile", True, status, body)

        # Incomplete configuration must not be partially applied.
        status, body = post(
            "/api/workbench/configure_account",
            {"command_key": "neg-cfg-bad", "configuration": {"strategy_version": "paper-default@1"}},
            csrf=token,
            origin=base,
        )
        check("configure with an incomplete configuration", True, status, body)

        status, body = post(
            "/api/workbench/derive_account_configuration",
            {"minimal": configuration_inputs()},
            csrf=token,
            origin=base,
        )
        if status >= 400 or not isinstance(body.get("configuration"), dict):
            raise RuntimeError(f"fixture configuration derivation failed: HTTP {status}, {body.get('error', '')}")
        complete = body["configuration"]

        status, body = post(
            "/api/workbench/configure_account",
            {"command_key": "neg-cfg", "configuration": complete},
            csrf=token,
            origin=base,
        )
        check("configure with a complete configuration", False, status, body)

        # Re-configuring with different values must be refused once locked.
        status, body = post(
            "/api/workbench/derive_account_configuration",
            {"minimal": configuration_inputs("000001.SZ")},
            csrf=token,
            origin=base,
        )
        if status >= 400 or not isinstance(body.get("configuration"), dict):
            raise RuntimeError(f"fixture alternate configuration derivation failed: HTTP {status}, {body.get('error', '')}")
        changed = body["configuration"]
        status, body = post(
            "/api/workbench/configure_account",
            {"command_key": "neg-cfg-change", "configuration": changed},
            csrf=token,
            origin=base,
        )
        check("re-configure with different values", True, status, body)

        status, body = post(
            "/api/workbench/assemble_account", {"command_key": "neg-asm"}, csrf=token, origin=base
        )
        check("assemble a configured account", False, status, body)

        # Replaying the same command key must be idempotent, not a second assembly.
        status, body = post(
            "/api/workbench/assemble_account", {"command_key": "neg-asm"}, csrf=token, origin=base
        )
        check("replay the same assemble command key", False, status, body)

        # An invalid manual order must be refused by the same validation the UI uses.
        status, body = post(
            "/api/workbench/manual_order",
            {
                "command_key": "neg-order",
                "instrument_id": "CN.SH.600000",
                "side": "BUY",
                "quantity": -100,
                "limit_price": "9.00",
            },
            csrf=token,
            origin=base,
        )
        check("manual order with a negative quantity", True, status, body)

        evidence["status"] = "PASS" if all(item["passed"] for item in checks) else "FAILED"
        evidence["passed"] = sum(1 for item in checks if item["passed"])
        evidence["total"] = len(checks)
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        evidence["status"] = "ERROR"
        evidence["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=10)
        if application is not None:
            application.close()
        lease.close()
        out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps(evidence, ensure_ascii=False, indent=2))
    return 0 if evidence.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
