"""Re-run the real MiMo -> observed-data -> team -> Paper chain in isolation.

The script creates a fresh profile, uses the product's normal bootstrap and
resource factory, and substitutes only a bounded Paper clock so a scheduled
intraday slot is deterministic.  Broker and Live capabilities remain disabled.
The key is read from ``AQN_MODEL_API_KEY`` and is never printed or persisted in
the evidence report.
"""

from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import tempfile
import traceback

from aq_next.data.trading_calendar import SHANGHAI
from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.paper_runtime_resources import build_product_runtime_resources
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_scheduler import BoundedClock
from aq_next.workbench import Workbench


QUICK_MODEL = "mimo-v2.5"
DEEP_MODEL = "mimo-v2.5-pro"


class ControlledPaperClock:
    def __init__(self, current: datetime) -> None:
        self.current = current

    def reading(self) -> ClockReading:
        return ClockReading(self.current, self.current + timedelta(seconds=1), "UAT_CONTROLLED_PAPER_TIME")

    def bounded(self) -> BoundedClock:
        return BoundedClock(self.current, self.current + timedelta(seconds=1), "UAT_CONTROLLED_PAPER_TIME", True)

    def research(self) -> datetime:
        return self.current


def _resource_factory(clock: ControlledPaperClock):
    def factory(profile: Path, configuration: dict[str, object]):
        resources = build_product_runtime_resources(profile, configuration)
        if resources.event_resolver is not None:
            resources.event_resolver._clock = clock.reading
        capability = resources.readiness_capability
        if capability is not None:
            capability = replace(capability, trusted_clock_ready=True)
        return replace(
            resources,
            ledger_clock=clock.reading,
            research_clock=clock.research,
            trusted_clock_ready=True,
            readiness_capability=capability,
        )

    return factory


def _config(key: str) -> dict[str, object]:
    return {
        "provider_type": "openai-compatible",
        "base_url": "https://api.xiaomimimo.com/v1",
        "quick_model": QUICK_MODEL,
        "deep_model": DEEP_MODEL,
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "api_key": key,
        "timeout": 180,
        "max_retries": 1,
        "max_output_tokens": 512,
        "max_input_bytes": 64000,
        "budget_total_units": "64",
        "budget_max_request_units": "4",
        "budget_max_calls": 32,
        "display_name": "Xiaomi MiMo",
        "enabled": True,
    }


def run(profile: Path, key: str) -> dict[str, object]:
    if (profile / "paper.sqlite3").exists():
        raise RuntimeError(
            "profile already contains a Paper account; pass a new empty --profile path"
        )
    profile.mkdir(parents=True, exist_ok=True)
    current = datetime(2026, 9, 21, 10, 0, 5, tzinfo=SHANGHAI)
    clock = ControlledPaperClock(current)
    lease = ProfileLease.acquire(profile)
    application = None
    evidence: dict[str, object] = {
        "schema": "AQN-MIMO-PAPER-UAT/1",
        "profile": str(profile),
        "model": {"quick": QUICK_MODEL, "deep": DEEP_MODEL},
        "clock_origin": "UAT_CONTROLLED_PAPER_TIME",
        "broker_capability": False,
        "live_capability": False,
    }
    try:
        Workbench(profile).execute("save_model_settings", {"command_key": "mimo-uat-save", "config": _config(key)})
        application = create_bootstrap_application(profile, lease, resource_factory=_resource_factory(clock))
        workbench = bootstrap_workbench_for(application)
        evidence["initialize"] = workbench.execute(
            "initialize_account", {"command_key": "mimo-uat-init", "initial_cash": "1000000.00"}
        )
        derived = workbench.execute(
            "derive_account_configuration",
            {
                "minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": QUICK_MODEL,
                    "model_provider_id": "openai-compatible",
                    "schedule": {
                        "schedule_id": "MIMO-UAT-SCHEDULE",
                        "version": 1,
                        "calendar_id": "MIMO-UAT-CALENDAR",
                        "run_times": ["10:00:00"],
                        "window_start": "09:30:00",
                        "window_end": "15:00:00",
                        "freeze_time": "15:00:00",
                    },
                }
            },
        )
        evidence["calendar_provenance"] = derived.get("calendar_provenance")
        evidence["configure"] = workbench.execute(
            "configure_account", {"command_key": "mimo-uat-config", "configuration": derived["configuration"]}
        )
        evidence["assemble"] = workbench.execute("assemble_account", {"command_key": "mimo-uat-assemble"})
        evidence["open_before_bind"] = workbench.execute(
            "open_paper_application", {"command_key": "mimo-uat-open"}
        )
        evidence["bind"] = workbench.execute(
            "bind_execution_policy", {"command_key": "mimo-uat-bind"}
        )
        evidence["start"] = workbench.execute(
            "start_paper_application", {"command_key": "mimo-uat-start"}
        )
        tick = application.paper_application.tick(clock.bounded())
        evidence["automatic_cycle"] = dict(tick)
        status = workbench.status()
        evidence["status_summary"] = {
            "application": status.get("application"),
            "scheduler": status.get("scheduler"),
            "research_team": status.get("research_team"),
        }
        evidence["status"] = "PASS" if tick.get("status") == "SUCCEEDED" else "FAILED"
    except Exception as exc:  # noqa: BLE001 - evidence driver must report stable failure
        evidence.update({"status": "FAILED", "error_type": type(exc).__name__, "error_code": getattr(exc, "code", None)})
        traceback.print_exc()
    finally:
        if application is not None:
            application.close()
        lease.close()
    return evidence


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, help="fresh profile directory; defaults to a temp directory")
    parser.add_argument("--output-json", type=Path, default=Path("build/mimo-paper-uat.json"))
    args = parser.parse_args(argv)
    key = os.environ.get("AQN_MODEL_API_KEY", "").strip()
    if not key:
        parser.error("missing AQN_MODEL_API_KEY")
    profile = args.profile or Path(tempfile.mkdtemp(prefix="aqn-mimo-paper-uat-")) / "profile"
    evidence = run(profile.resolve(), key)
    rendered = json.dumps(evidence, ensure_ascii=False, indent=2, default=str)
    print(rendered)
    args.output_json.parent.mkdir(parents=True, exist_ok=True)
    args.output_json.write_text(rendered + "\n", encoding="utf-8")
    print("EVIDENCE_WRITTEN", args.output_json)
    return 0 if evidence.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
