from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_application import (
    PaperApplicationError,
    open_assembled_paper_application,
    spec_from_account_configuration,
)
from aq_next.paper_account_config import expected_binding_digests
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_profile import parse_paper_profile, publish_c16_paper_profile_manifest
from aq_next.paper_scheduler import BoundedClock, ScheduleManifest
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
                    "rationale": "assembled open fixture",
                    "evidence_refs": [binding["evidence_refs"][0]],
                    "counter_evidence": ["not ready"],
                    "invalidation_conditions": ["input changes"],
                }
                for instrument_id in binding["instruments"]
            ],
        }
        response = json.dumps(
            {"choices": [{"message": {"content": json.dumps(content)}}], "usage": {"completion_tokens": 12}}
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)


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


def _assemble(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    application = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(application)
    workbench.execute(
        "initialize_account", {"command_key": "init-open", "initial_cash": "90000.00"}
    )
    workbench.execute(
        "configure_account",
        {"command_key": "cfg-open", "configuration": _config_payload()},
    )
    workbench.execute("assemble_account", {"command_key": "asm-open"})
    config = workbench.status()["account_configuration"]["configuration"]
    application.close()
    lease.close()
    return config


def test_open_assembled_same_account_keeps_paper_default_and_not_ready(model_url, tmp_path):
    profile = tmp_path / "profile"
    config = _assemble(profile)
    lease = ProfileLease.acquire(profile)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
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
    assert spec.real_data_ready is False
    assert spec.trusted_clock_ready is False
    assert type(spec.policy).__name__ == "PaperDefaultPolicy"

    # Assembly has already run the normal post-assembly publisher. Rechecking
    # publication must reuse that manifest without changing the original C16
    # spec, config, or ledger used by the established open path.
    spec_before_publication = spec
    config_bytes_before_publication = (profile / "paper-account-config.json").read_bytes()
    ledger_before = (profile / "paper.sqlite3").read_bytes()
    manifest_bytes_before_publication = (profile / "paper-profile.json").read_bytes()
    manifest_id_before_publication = parse_paper_profile(
        manifest_bytes_before_publication
    ).profile_id
    publication = publish_c16_paper_profile_manifest(lease)
    spec_after_publication = spec_from_account_configuration(
        config,
        model_grant_id="local-qwen3-4b",
        model_grant_version=1,
        model_account_id="local-model",
        model_name="qwen3-4b",
        model_provider_id="llama-cpp",
    )
    assert publication.outcome == "EXISTING"
    assert publication.manifest.profile_id == manifest_id_before_publication
    assert spec_after_publication == spec_before_publication
    assert (profile / "paper-account-config.json").read_bytes() == config_bytes_before_publication
    assert (profile / "paper.sqlite3").read_bytes() == ledger_before
    assert (profile / "paper-profile.json").read_bytes() == manifest_bytes_before_publication
    application = open_assembled_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _task: None,
    )
    try:
        assert application._profile_manifest is None
        assert application._account_configuration_digest == config["digest"]
        status = application.status()
        assert status["broker_capability"] is False
        assert status["live_capability"] is False
        assert status["status"] == "NOT_READY"
        assert "REAL_DATA_NOT_READY" in status["reasons"]
        ledger = status["runtime"]["ledger"]
        assert ledger["origin"] == "PAPER_DEFAULT"
        assert ledger["account_id"] == config["account_id"]
        assert ledger["initial_cash"] == "90000.00"
        assert ledger["cash"] == "90000.00"
        assert not ledger["orders"]
        assert not ledger["lots"]
        assert ledger["policy_bindings"] == {}
        assert ledger["calendar_bindings"] == {}
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before

        bind = application.bind_execution_policy(command_key="bind-open-1")
        assert bind["status"] == "BOUND"
        assert bind["policy_id"] == "PAPER_DEFAULT_POLICY"
        bound = application.status()["runtime"]["ledger"]
        assert bound["origin"] == "PAPER_DEFAULT"
        assert bound["cash"] == "90000.00"
        assert "PAPER_DEFAULT_POLICY" in bound["policy_bindings"]
        assert "SSE-2026" in bound["calendar_bindings"]
        again = application.bind_execution_policy(command_key="bind-open-1")
        assert again["status"] == "BOUND"
        assert again["version"] == bind["version"]
        # A different key on already-correct bindings is a no-op, not a conflict.
        noop = application.bind_execution_policy(command_key="bind-open-2")
        assert noop["status"] == "BOUND"
        assert noop["version"] == bind["version"]
        assert application.status()["runtime"]["ledger"]["cash"] == "90000.00"
    finally:
        application.close()
        lease.close()


def test_open_requires_assembled_profile(model_url, tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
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
        {**_config_payload(), "account_id": "paper-account-x", "initial_cash": "1.00"},
        model_grant_id="local-qwen3-4b",
        model_grant_version=1,
        model_account_id="local-model",
        model_name="qwen3-4b",
        model_provider_id="llama-cpp",
    )
    try:
        with pytest.raises(PaperApplicationError) as failure:
            open_assembled_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=spec,
                snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
                budget_client=client,
                ledger_clock=clock,
                research_clock=lambda: datetime.fromisoformat(clock.value),
                snapshot_resolver=lambda _task: None,
            )
        assert failure.value.code in {
            "PAPER_APPLICATION_NOT_ASSEMBLED",
            "PAPER_APPLICATION_ASSEMBLY_INVALID",
            "PAPER_APPLICATION_RECOVERY_FILE_MISSING",
            "PAPER_APPLICATION_OPEN_FAILED",
            "PAPER_APPLICATION_CONFIG_INVALID",
        }
        assert not (profile / "paper.sqlite3").exists()
    finally:
        lease.close()
