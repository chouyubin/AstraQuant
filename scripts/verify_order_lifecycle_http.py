"""End-to-end HTTP evidence for the Paper order lifecycle (cancel and replace).

Drives the ordinary product routes on a real account with real market data and
the real local model, then exercises the commands a user actually has:

    submit a manual order -> cancel it -> verify the reservation is released
    submit another order  -> replace it -> verify the old one is superseded

Everything goes through ``/api/workbench/*``; the ledger is read back directly
so the assertions are about persisted state, not about the response body.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import traceback
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from aq_next.paper_bootstrap import create_bootstrap_application  # noqa: E402
from aq_next.persistence.profile_lease import ProfileLease  # noqa: E402
from aq_next.web import handler_for_bootstrap  # noqa: E402
from run_paper_real_uat import (  # noqa: E402
    ControlledPaperClock,
    _clock_time,
    build_minimal_configuration,
    parse_args,
    resource_factory_for,
)


def _read_ledger(profile: Path) -> dict:
    import sqlite3

    ledger = profile / "paper.sqlite3"
    with sqlite3.connect(f"file:{ledger}?mode=ro", uri=True) as db:
        return json.loads(db.execute("SELECT body FROM state").fetchone()[0])


def _split_script_options(argv: list[str]) -> tuple[list[str], Path | None]:
    """Strip this script's own options, leaving the driver's full argument set.

    ``run_paper_real_uat.parse_args`` owns the configuration namespace (symbols,
    calendar, data binding, model and source-owner profile).  This script adds
    only ``--out`` and ``--attempts`` on top of it, so they are removed before
    the driver's parser sees the remainder.
    """
    out: Path | None = None
    cleaned: list[str] = []
    index = 0
    while index < len(argv):
        token = argv[index]
        if token == "--out" and index + 1 < len(argv):
            out = Path(argv[index + 1])
            index += 2
            continue
        if token.startswith("--out="):
            out = Path(token.partition("=")[2])
            index += 1
            continue
        if token == "--attempts" and index + 1 < len(argv):
            index += 2
            continue
        if token.startswith("--attempts="):
            index += 1
            continue
        cleaned.append(token)
        index += 1
    return cleaned, out


def main(argv: list[str] | None = None) -> int:
    command_line = list(sys.argv[1:] if argv is None else argv)
    cleaned, requested_out = _split_script_options(command_line)
    args = parse_args(cleaned)

    profile = args.profile.resolve()
    profile.mkdir(parents=True, exist_ok=True)
    out = requested_out or (profile / "order-lifecycle.json")
    model_source_profile = args.model_source_profile.resolve(strict=True)
    from datetime import datetime, timedelta, timezone

    shanghai = timezone(timedelta(hours=8), "Asia/Shanghai")
    day = datetime.fromisoformat(args.run_date).date()
    clock = ControlledPaperClock(
        datetime.combine(day, _clock_time("14:50:30"), tzinfo=shanghai),
        datetime.combine(day, _clock_time("14:59:00"), tzinfo=shanghai),
    )

    lease = ProfileLease.acquire(profile)
    model_source_lease = ProfileLease.acquire(model_source_profile)
    application = server = thread = None
    evidence: dict = {"profile": str(profile), "checks": []}
    try:
        application = create_bootstrap_application(
            profile,
            lease,
            resource_factory=resource_factory_for(
                clock,
                profile_lease=lease,
                model_source_profile=model_source_profile,
                model_source_lease=model_source_lease,
            ),
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        javascript = urlopen(base + "/workbench.js", timeout=60).read().decode("utf-8")
        token = json.loads(javascript.splitlines()[0].split("=", 1)[1].removesuffix(";"))

        def post(path: str, payload: dict):
            request = Request(
                base + path,
                data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token, "Origin": base},
                method="POST",
            )
            try:
                with urlopen(request, timeout=args.timeout_seconds) as response:
                    return response.status, json.loads(response.read().decode("utf-8") or "null")
            except HTTPError as exc:
                text = exc.read().decode("utf-8", errors="replace")
                try:
                    return exc.code, json.loads(text)
                except ValueError:
                    return exc.code, {"raw": text[:200]}

        def get(path: str):
            try:
                with urlopen(base + path, timeout=args.timeout_seconds) as response:
                    return response.status, json.loads(response.read().decode("utf-8") or "null")
            except HTTPError as exc:
                return exc.code, exc.read().decode("utf-8", errors="replace")[:300]

        def check(name: str, ok: bool, detail) -> None:
            evidence["checks"].append({"check": name, "passed": bool(ok), "detail": detail})

        status, _ = post("/api/workbench/initialize_account",
                         {"command_key": "lc-init", "initial_cash": args.initial_cash})
        check("initialize", status == 200, {"http_status": status})
        # Configuration is two steps because the browser cannot invent policy or
        # calendar digests any more: derivation computes the real ones, and the
        # operator then confirms that exact configuration.  Posting a
        # hand-written digest set would be rejected as non-derivable.
        status, derived = post("/api/workbench/derive_account_configuration",
                               {"minimal": build_minimal_configuration(args)})
        check("derive the account configuration", status == 200,
              {"http_status": status, "body": derived if status != 200 else None})
        if status != 200:
            raise RuntimeError(f"account configuration derivation failed: {derived}")
        status, _ = post("/api/workbench/configure_account",
                         {"command_key": "lc-config",
                          "configuration": derived["configuration"]})
        check("configure the account", status == 200, {"http_status": status})
        status, _ = post("/api/workbench/assemble_account", {"command_key": "lc-assemble"})
        check("assemble", status == 200, {"http_status": status})
        status, body = post("/api/workbench/open_paper_application", {"command_key": "lc-open"})
        check("open the Paper application", status == 200, {"http_status": status, "body": body})
        status, bound = post("/api/workbench/bind_execution_policy", {"command_key": "lc-bind"})
        check("bind the execution policy", status == 200, {"http_status": status, "body": bound})
        status, resumed = post("/api/workbench/resume", {"command_key": "lc-resume"})
        check("resume so new orders are accepted", status == 200,
              {"http_status": status, "body": resumed})
        status, state = get("/api/workbench")
        check("the application reports READY before ordering",
              status == 200 and state.get("application", {}).get("status") == "READY",
              {"http_status": status, "application": (state.get("application") or {}).get("status"),
               "reasons": (state.get("application") or {}).get("reasons")})

        # --- cancel path -----------------------------------------------------
        status, order = post("/api/workbench/manual_order", {
            "command_key": "lc-order-1", "instrument_id": f"CN.SH.{args.symbols[0].split(".")[0]}",
            "side": "BUY", "quantity": 100, "limit_price": "9.12",
        })
        check("submit a manual order", status == 200 and order.get("state") == "ACCEPTED",
              {"http_status": status, "state": order.get("state"), "body": order})
        if status != 200:
            raise RuntimeError(f"manual order rejected: {order}")
        order_id = order.get("order_id")
        before = _read_ledger(profile)
        evidence["reserved_before_cancel"] = before["orders"][order_id]["reserved_cash"]

        status, cancelled = post("/api/workbench/cancel_order",
                                 {"command_key": "lc-cancel-1", "order_id": order_id})
        check("cancel the pending order", status == 200 and cancelled.get("state") == "CANCELLED",
              {"http_status": status, "state": cancelled.get("state")})
        after = _read_ledger(profile)
        check("the cancelled order releases its reservation",
              after["orders"][order_id]["reserved_cash"] == "0.00"
              and after["orders"][order_id]["state"] == "CANCELLED",
              {"reserved_after": after["orders"][order_id]["reserved_cash"]})
        check("cancelling does not change cash",
              after["cash"] == before["cash"], {"cash": after["cash"]})

        status, replay = post("/api/workbench/cancel_order",
                              {"command_key": "lc-cancel-1", "order_id": order_id})
        check("replaying the cancel key is idempotent",
              status == 200 and replay.get("state") == "CANCELLED", {"http_status": status})

        status, refused = post("/api/workbench/cancel_order",
                               {"command_key": "lc-cancel-2", "order_id": order_id})
        check("cancelling a terminal order is refused", status >= 400,
              {"http_status": status, "body": refused})

        # --- replace path ----------------------------------------------------
        status, second = post("/api/workbench/manual_order", {
            "command_key": "lc-order-2", "instrument_id": f"CN.SH.{args.symbols[0].split(".")[0]}",
            "side": "BUY", "quantity": 100, "limit_price": "9.12",
        })
        check("submit a second manual order", status == 200 and second.get("state") == "ACCEPTED",
              {"http_status": status, "state": second.get("state"), "body": second})
        if status != 200:
            raise RuntimeError(f"second manual order rejected: {second}")
        second_id = second.get("order_id")

        status, replaced = post("/api/workbench/replace_order", {
            "command_key": "lc-replace-1", "order_id": second_id,
            "quantity": 100, "limit_price": "9.10",
        })
        check("replace the pending order", status == 200, {"http_status": status, "body": replaced})
        final = _read_ledger(profile)
        check("the replaced order is superseded, not rewritten",
              final["orders"][second_id]["state"] == "REPLACED", 
              {"state": final["orders"][second_id]["state"]})
        new_id = (replaced or {}).get("order_id")
        check("the replacement is a new accepted order",
              isinstance(new_id, str) and new_id != second_id
              and final["orders"].get(new_id, {}).get("state") == "ACCEPTED"
              and final["orders"][new_id]["terms"]["limit_price"] == "9.10",
              {"new_order_id": new_id})

        evidence["final_orders"] = {
            oid: {"state": order.get("state"), "reserved_cash": order.get("reserved_cash")}
            for oid, order in final["orders"].items()
        }
        evidence["status"] = "PASS" if all(item["passed"] for item in evidence["checks"]) else "FAILED"
        evidence["passed"] = sum(1 for item in evidence["checks"] if item["passed"])
        evidence["total"] = len(evidence["checks"])
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        evidence["status"] = "ERROR"
        evidence["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        # Cleanup must never hide the evidence: a busy scheduler or a lease that
        # refuses to close is reported, not raised.
        try:
            if server is not None:
                server.shutdown()
                server.server_close()
            if thread is not None:
                thread.join(timeout=10)
            if application is not None:
                application.close()
        except Exception as exc:  # noqa: BLE001
            evidence["cleanup_error"] = f"{type(exc).__name__}: {exc}"
        try:
            lease.close()
        except Exception as exc:  # noqa: BLE001
            evidence["lease_close_error"] = f"{type(exc).__name__}: {exc}"
        try:
            model_source_lease.close()
        except Exception as exc:  # noqa: BLE001
            evidence["model_source_lease_close_error"] = f"{type(exc).__name__}: {exc}"
        out.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(json.dumps(evidence, ensure_ascii=False, indent=2, default=str))
    return 0 if evidence.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
