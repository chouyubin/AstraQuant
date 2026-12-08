"""Verify the product's ordinary HTTP surface and the model-settings round trip.

Covers the read-only routes the six pages depend on, the settings write path
(save -> read back -> reject an invalid endpoint), and the workbench read
actions.  Everything goes through the real ``/api/*`` routes and the real
``execute`` action whitelist, so a route that only works from an internal
factory would fail here.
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


# Live on the product host.
LIVE_ROUTES = (
    "/api/workbench",
    "/api/market-data?symbol=600000.SH&interval=1d&limit=20",
    "/api/market-data?symbol=600000.SH&interval=5m&limit=60",
)

# Retired legacy routes.  The product host answers 410 Gone by design and the
# six pages must not depend on them; they are asserted here so a regression that
# silently re-enables or re-uses one is caught.
RETIRED_ROUTES = ("/api/history", "/api/latest", "/api/session")

# Actions are posted to /api/workbench/<action> with the payload as the body.
READ_ACTIONS = ("model_settings", "data_sources", "strategy_workspace")


def _import_document() -> dict:
    """A minimal, explicitly marked import document.

    Mirrors the shape the product's own snapshot importer accepts; the locator
    is deliberately unresolvable so nothing can be fetched from it later.
    """
    instruments = [
        {"instrument_id": "CN.SH.600519", "symbol": "600519.SH", "name": "surface fixture", "exchange": "SSE"},
    ]
    rows = [
        {
            "instrument_id": item["instrument_id"], "trade_date": "2026-09-14",
            "available_at": "2026-09-14T17:00:00+08:00",
            "open": "10.00", "high": "10.00", "low": "10.00", "close": "10.00", "volume": 10000,
        }
        for item in instruments
    ]
    return {
        "schema": "AQN-MARKET-SNAPSHOT/0.1", "snapshot_id": "surface-import", "revision_id": "surface-r1",
        "supersedes": None, "snapshot_at": "2026-09-14T18:00:00+08:00", "timezone": "Asia/Shanghai",
        "source": {"provider_id": "SURFACE_FIXTURE", "origin": "OBSERVED", "locator": "do-not-open://fixture"},
        "instruments": instruments,
        "calendar": [
            {"exchange": "SSE", "trade_date": "2026-09-14", "is_trading_day": True,
             "available_at": "2026-09-13T18:00:00+08:00"}
        ],
        "prices": {"raw": rows, "research_adjusted": [{**row, "adjustment_version": "SURFACE@1"} for row in rows]},
        "financials": [],
        "event_responses": [],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    profile = args.profile.resolve()
    profile.mkdir(parents=True, exist_ok=True)
    out = args.out or (profile / "surface.json")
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

        def record(name: str, ok: bool, detail) -> None:
            checks.append({"check": name, "passed": bool(ok), "detail": detail})

        def get(path: str):
            try:
                with urlopen(base + path, timeout=60) as response:
                    return response.status, json.loads(response.read().decode("utf-8") or "null")
            except HTTPError as exc:
                return exc.code, exc.read().decode("utf-8", errors="replace")[:200]

        def act(action: str, payload: dict | None = None):
            request = Request(
                base + "/api/workbench/" + action,
                data=json.dumps(payload if payload is not None else {}, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token, "Origin": base},
                method="POST",
            )
            try:
                with urlopen(request, timeout=60) as response:
                    return response.status, json.loads(response.read().decode("utf-8") or "null")
            except HTTPError as exc:
                text = exc.read().decode("utf-8", errors="replace")
                try:
                    return exc.code, json.loads(text)
                except ValueError:
                    return exc.code, {"raw": text[:200]}

        for path in LIVE_ROUTES:
            status, body = get(path)
            record(f"GET {path}", status == 200, {"http_status": status, "body_type": type(body).__name__})

        for path in RETIRED_ROUTES:
            status, body = get(path)
            record(f"GET {path} is retired (410)", status == 410, {"http_status": status})

        for action in READ_ACTIONS:
            status, body = act(action)
            record(f"workbench action {action}", status == 200, {"http_status": status})

        # --- model settings round trip ---------------------------------------
        status, saved = act(
            "save_model_settings",
            {
                "command_key": "surface-save-1",
                "config": {
                    "provider_type": "openai-compatible",
                    "display_name": "surface probe",
                    "deep_model": "probe-model",
                    "quick_model": "probe-model",
                    "base_url": "http://127.0.0.1:9/v1",
                    "protocol": "openai-chat-completions",
                    "deployment": "USER_CONFIGURED_LOCAL",
                    "timeout": 30,
                    "max_retries": 0,
                    "enabled": True,
                },
            },
        )
        record("save a valid local model configuration", status == 200, {"http_status": status})

        status, readback = act("model_settings")
        config = (readback or {}).get("config") if isinstance(readback, dict) else None
        record(
            "read back the saved model configuration",
            status == 200 and isinstance(config, dict) and config.get("base_url") == "http://127.0.0.1:9/v1",
            {"http_status": status, "base_url": (config or {}).get("base_url")},
        )
        record(
            "no credential material is returned to the browser",
            isinstance(config, dict) and "api_key" not in config and "api_key_set" in config,
            {"keys": sorted(config) if isinstance(config, dict) else None},
        )

        # A public plain-HTTP endpoint must be refused for a local deployment.
        status, rejected = act(
            "save_model_settings",
            {
                "command_key": "surface-save-2",
                "config": {
                    "provider_type": "openai-compatible",
                    "deep_model": "probe-model",
                    "quick_model": "probe-model",
                    "base_url": "http://example.com/v1",
                    "protocol": "openai-chat-completions",
                    "deployment": "USER_CONFIGURED_LOCAL",
                },
            },
        )
        record("refuse a non-local endpoint for a local deployment", status >= 400, {"http_status": status})

        # An unknown field must be refused rather than silently ignored.
        status, rejected = act(
            "save_model_settings",
            {
                "command_key": "surface-save-3",
                "config": {"provider_type": "openai-compatible", "not_a_real_field": 1},
            },
        )
        record("refuse an unknown configuration field", status >= 400, {"http_status": status})

        # --- strategy workspace ---------------------------------------------
        status, saved_strategy = act("save_strategy", {
            "command_key": "surface-strategy-1",
            "content": "只做低估值、低波动标的；单标的仓位上限 20%。",
            "title": "surface draft",
            "base_version": 0,
        })
        record("save a strategy draft", status == 200 and saved_strategy.get("status") == "SAVED",
               {"http_status": status, "body": saved_strategy})

        status, workspace = act("strategy_workspace")
        current = ((workspace or {}).get("strategy") or {}).get("current") if isinstance(workspace, dict) else None
        record("read the saved strategy draft back",
               status == 200 and isinstance(current, dict)
               and current.get("title") == "surface draft" and current.get("version") == 1,
               {"http_status": status, "current": current})

        status, refused = act("save_strategy", {"command_key": "surface-strategy-2", "content": "x"})
        record("refuse an incomplete strategy save", status >= 400, {"http_status": status})

        # --- data source registry -------------------------------------------
        # The product configures the providers it ships with; adding a brand new
        # custom provider is not offered by the workbench (the legacy add route
        # is retired with 410) and the settings page exposes no such control.
        status, saved_source = act("save_data_source", {
            "command_key": "surface-source-1",
            "provider_id": "LOCAL_REPLAY",
            "base_url": "local://replay",
            "auth_env": "",
            "enabled": True,
        })
        record("configure a shipped data source", status == 200,
               {"http_status": status, "body": saved_source})

        status, sources = act("data_sources")
        listed = sources.get("data_sources") if isinstance(sources, dict) else sources
        record("read the data source registry back",
               status == 200 and isinstance(listed, list)
               and any(item.get("provider_id") == "LOCAL_REPLAY" for item in listed),
               {"http_status": status, "count": len(listed) if isinstance(listed, list) else None})

        status, refused = act("save_data_source", {
            "command_key": "surface-source-2", "provider_id": "not-registered",
            "base_url": "x", "auth_env": "", "enabled": True,
        })
        record("refuse a data source that is not registered", status >= 400, {"http_status": status})

        # --- data entry points -------------------------------------------------
        # Two entry points, with deliberately different trust.  The pinned free
        # capture produces OBSERVED_FREE; a hand-supplied file produces
        # IMPORTED_UNVERIFIED and can never stand in for observed data.  Once the
        # Paper host is running its autonomous chain, a generic import is refused
        # by the workbench itself (PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED),
        # which this profile never reaches.
        # A hand import is delegated to the profile-bound workbench, so the
        # route is reachable before the Paper host opens.  It must land as
        # IMPORTED_UNVERIFIED with no real-data or research eligibility, and it
        # must not touch the ledger.
        document = json.dumps(_import_document(), ensure_ascii=False, separators=(",", ":"))
        status, imported = act("import", {"document": document, "cutoff": "2026-09-14T18:00:00+08:00"})
        record("import a hand-supplied snapshot",
               status == 200 and imported.get("origin") == "IMPORTED_UNVERIFIED",
               {"http_status": status, "origin": imported.get("origin")})
        record("a hand import grants no real-data or research eligibility",
               imported.get("real_data_eligible") is False
               and imported.get("research_eligible") is False,
               {"real_data_eligible": imported.get("real_data_eligible"),
                "research_eligible": imported.get("research_eligible")})

        status, refused = act("import", {"document": "{}", "cutoff": "not-a-time"})
        record("refuse a malformed import before any parsing",
               status >= 400, {"http_status": status})

        status, refused = act("import", {
            "document": json.dumps(_import_document(), ensure_ascii=False, separators=(",", ":")),
            "cutoff": "2026-09-14T18:00:00+08:00",
            "synthetic": True,
        })
        record("refuse an import that smuggles a trust field",
               status >= 400, {"http_status": status, "body": refused})

        status, refused = act("import", {
            "document": "x" * (512 * 1024 + 1),
            "cutoff": "2026-09-14T18:00:00+08:00",
        })
        record("refuse an oversize import document",
               status >= 400, {"http_status": status, "body": refused})

        # The reachable data path is the pinned free-daily-bar capture, which the
        # host does delegate.  It must fail on its own business preconditions --
        # never with the bootstrap whitelist error that would mean the route is
        # unreachable.
        status, captured = act("capture_free_snapshot",
                               {"command_key": "surface-free-1", "begin": "2026-09-01", "end": "2026-09-07"})
        record("the free-daily-bar capture route is reachable",
               "PAPER_BOOTSTRAP_NOT_READY" not in json.dumps(captured, ensure_ascii=False),
               {"http_status": status, "body": captured})

        status, refused = act("capture_free_snapshot", {"command_key": "surface-free-2", "begin": "2026-09-01"})
        record("refuse an incomplete capture request",
               status >= 400
               and "PAPER_BOOTSTRAP_NOT_READY" not in json.dumps(refused, ensure_ascii=False),
               {"http_status": status, "body": refused})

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
