"""CONTROLLED same-account open → bind → reopen on an isolated profile."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_account_assembly import inspect_assembled_runtime_gaps
from aq_next.paper_application import (
    open_assembled_paper_application,
    spec_from_account_configuration,
)
from aq_next.paper_account_config import expected_binding_digests
from aq_next.paper_bootstrap import (
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


class _Clock:
    value = "2026-09-15T18:01:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


class _ModelHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        payload = json.loads(raw)
        binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
        content = {
            "task_id": binding["task_id"],
            "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [
                {
                    "instrument_id": instrument_id,
                    "action": "HOLD",
                    "rationale": "controlled open-bind fixture",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence": ["not ready"],
                    "invalidation_conditions": ["input changes"],
                }
                for instrument_id in binding["instruments"]
            ],
        }
        response = json.dumps(
            {
                "choices": [{"message": {"content": json.dumps(content)}}],
                "usage": {"completion_tokens": 12},
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


def _config_payload():
    body = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "a" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "b" * 64,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "intraday-open",
            "version": 1,
            "calendar_id": "SSE-2026",
            "trading_days": ["2026-09-15", "2026-09-16"],
            "run_times": ["10:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
            "schema": "AQN-PAPER-SCHEDULE/1",
        },
        "symbols": ["600000.SH"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    # The write path proves the digests describe the policy and calendar the
    # body actually names, so a hardcoded placeholder can no longer be saved.
    body["policy_digest"], body["calendar_digest"] = expected_binding_digests(
        policy_id=body["policy_id"],
        symbols=body["symbols"],
        calendar_id=body["calendar_id"],
        trading_days=body["schedule"]["trading_days"],
    )
    return body


@pytest.fixture
def model_url():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _ModelHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/v1"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _open_app(profile: Path, lease: ProfileLease, model_url: str, config):
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    try:
        budget.register_grant(
            BudgetGrant(
                "local-qwen3-4b",
                1,
                "local-model",
                BudgetKind.MODEL,
                "USD",
                Decimal("20"),
                Decimal("1"),
                20,
                128,
            )
        )
    except Exception:
        pass
    client = BudgetedModelClient(
        store=budget,
        grant_id="local-qwen3-4b",
        provider_config=LLMProviderConfig(
            "openai-compatible", model_url, "qwen3-4b", "fixture-model", 30, 2
        ),
        api_key="test-secret",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "llama-cpp"
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )
    clock = _Clock()
    spec = spec_from_account_configuration(
        config,
        model_grant_id="local-qwen3-4b",
        model_grant_version=1,
        model_account_id="local-model",
        model_name="qwen3-4b",
        model_provider_id="llama-cpp",
    )
    return open_assembled_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
    )


def test_open_bind_reopen_same_account(model_url, tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        bootstrap = create_bootstrap_application(profile, lease)
        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute(
            "initialize_account",
            {"command_key": "cb-init-1", "initial_cash": "90000.00"},
        )
        workbench.execute(
            "configure_account",
            {"command_key": "cb-cfg-1", "configuration": _config_payload()},
        )
        workbench.execute("assemble_account", {"command_key": "cb-asm-1"})
        config = workbench.status()["account_configuration"]["configuration"]
        account_id = workbench.status()["account_setup"]["account"]["account_id"]
        bootstrap.close()

        gaps_before = inspect_assembled_runtime_gaps(profile)
        assert gaps_before.get("policy_bound") is False
        assert "PAPER_DEFAULT_POLICY_NOT_BOUND" in gaps_before["gaps"]

        app = _open_app(profile, lease, model_url, config)
        status = app.status()
        assert status["status"] == "NOT_READY"
        assert status["runtime"]["ledger"]["account_id"] == account_id
        assert status["runtime"]["ledger"]["cash"] == "90000.00"
        assert status["runtime"]["ledger"]["origin"] == "PAPER_DEFAULT"
        assert status["runtime"]["ledger"]["policy_bindings"] == {}

        bind = app.bind_execution_policy(command_key="cb-bind-1")
        assert bind["status"] == "BOUND"
        bound = app.status()["runtime"]["ledger"]
        assert "PAPER_DEFAULT_POLICY" in bound["policy_bindings"]
        assert "SSE-2026" in bound["calendar_bindings"]
        assert bound["cash"] == "90000.00"
        app.close()

        gaps_after = inspect_assembled_runtime_gaps(profile)
        assert gaps_after.get("policy_bound") is True
        assert "PAPER_DEFAULT_POLICY_NOT_BOUND" not in gaps_after["gaps"]

        lease.close()
        lease = ProfileLease.acquire(profile)
        app2 = _open_app(profile, lease, model_url, config)
        status2 = app2.status()
        assert status2["runtime"]["ledger"]["account_id"] == account_id
        assert status2["runtime"]["ledger"]["cash"] == "90000.00"
        assert "PAPER_DEFAULT_POLICY" in status2["runtime"]["ledger"]["policy_bindings"]
        again = app2.bind_execution_policy(command_key="cb-bind-2")
        assert again["status"] == "BOUND"
        app2.close()
    finally:
        lease.close()
