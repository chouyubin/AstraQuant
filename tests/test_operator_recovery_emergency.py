from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import time

import pytest

import test_paper_team_runtime_v2 as team_runtime_fixtures
import test_research_team_v2_five_roles as team_role_fixtures
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import ClockReading, LedgerError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.team import MODEL_ROLE_IDS
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime import ApplicationRuntimeError

from test_paper_start_application import (
    _assembled_profile,
    _ready_resource_factory,
)


def test_bootstrap_emergency_stop_survives_reopen_and_release_does_not_resume(
    tmp_path: Path, monkeypatch,
):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    reopened = None
    try:
        assert bootstrap.start_paper_application(
            command_key="emergency-prerequisite-start",
        )["status"] == "STARTED"
        app = bootstrap.paper_application
        recovery_identity = {
            "schema": "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1",
            "run_id": "TEAMRUN2-fixture",
            "task_id": "task-fixture",
            "team_binding_hash": "a" * 64,
            "account_id": app._spec.account_id,
            "profile_id": app._safe15_identity()["profile_id"],
            "role_record_ids": ["role-a", "role-b", "role-c", "role-d", "role-e"],
        }
        identity_calls = []
        def fixture_manual_identity(*_args, **_kwargs):
            identity_calls.append(True)
            return recovery_identity

        monkeypatch.setattr(app._runtime, "team_recovery_identity", fixture_manual_identity)
        app.control("team-recovery-pause", "PAUSE")
        recovery_status = app.status()["team_recovery"]
        assert recovery_status["status"] in {"PENDING", "EVALUATING", "WAITING"}
        assert recovery_status["subject"]["requested_action"] == "PAUSE"
        assert identity_calls == []
        recovered = bootstrap_workbench_for(bootstrap).execute(
            "team_recovery_resume",
            {
                "command_key": "team-recovery-resume",
                "team_run_id": "TEAMRUN2-fixture",
                "reason": "five completed roles reviewed",
            },
        )
        assert identity_calls == [True]
        assert recovered["scheduler"]["plan_state"] == "ACTIVE"
        assert any(
            row["kind"] == "TEAM_RECOVERY_DECIDED"
            for row in app._scheduler.event_facts(limit=100)["rows"]
        )
        before = bootstrap.paper_application._runtime.read_ledger()
        fills_before = before.get("fills")

        result = bootstrap_workbench_for(bootstrap).execute(
            "emergency_stop",
            {"command_key": "operator-emergency-1", "reason": "operator requested immediate stop"},
        )
        assert result["runtime"]["control"]["action"] == "stop"
        assert result["runtime"]["new_enabled"] is False
        assert result["scheduler"]["plan_state"] == "STOPPED"
        assert bootstrap.paper_application._scheduler.emergency_stop_status()["active"] is True
        assert bootstrap.paper_application._runtime.read_ledger().get("fills") == fills_before
        bootstrap.close()

        reopened = create_bootstrap_application(
            profile, lease, resource_factory=_ready_resource_factory(),
        )
        opened = reopened.open_paper_application(command_key="emergency-reopen")
        assert opened["host_origin"] == "OPENED_NOW"
        app = reopened.paper_application
        assert app._scheduler.emergency_stop_status()["active"] is True
        assert app._scheduler.status()["plan_state"] == "STOPPED"
        assert app._runtime.read_ledger()["new_enabled"] is False
        assert app._runtime.read_ledger().get("fills") == fills_before
        assert app._scheduler_thread is None

        blocked_start = reopened.start_paper_application(
            command_key="emergency-start-must-not-release",
        )
        assert blocked_start["status"] == "NOT_READY"
        assert blocked_start["reasons"] == ["PAPER_EMERGENCY_STOP_ACTIVE"]
        assert app._scheduler.emergency_stop_status()["active"] is True
        assert app._runtime.read_ledger()["new_enabled"] is False
        with pytest.raises(ApplicationRuntimeError) as resume_failure:
            app.control("emergency-resume", "RESUME")
        assert resume_failure.value.code == "PAPER_EMERGENCY_STOP_ACTIVE"
        with pytest.raises(ApplicationRuntimeError) as research_failure:
            app._runtime.research_snapshot(
                None, task_id="", expires_at=None, symbols=(), mode="",
            )
        assert research_failure.value.code == "PAPER_EMERGENCY_STOP_ACTIVE"
        with pytest.raises(ApplicationRuntimeError) as observation_failure:
            app.research_observation_only(command_key="emergency-observation")
        assert observation_failure.value.code == "PAPER_EMERGENCY_STOP_ACTIVE"
        with pytest.raises(BootstrapApplicationError) as team_request_failure:
            bootstrap_workbench_for(reopened).execute(
                "team_recovery_resume", {"command_key": "bad-team-recovery"},
            )
        assert getattr(team_request_failure.value, "code", None) == "TEAM_RECOVERY_REQUEST_INVALID"
        with pytest.raises(LedgerError) as order_failure:
            app._runtime._coordinator._coordinator.submit_manual_order(
                command_key="emergency-manual-order",
                instrument_id="600000.SH",
                side="BUY",
                quantity=100,
                limit_price="10.00",
                target_date=app._runtime._ledger.clock().lower.date().isoformat(),
                policy_id=app._spec.policy.policy_id,
                calendar_id=app._spec.calendar_id,
            )
        assert order_failure.value.code == "PAPER_EMERGENCY_STOP_ACTIVE"

        released = bootstrap_workbench_for(reopened).execute(
            "release_emergency_stop", {"command_key": "operator-release-1"},
        )
        assert released == {"active": False, "plan_state": "STOPPED"}
        assert app._scheduler.emergency_stop_status()["active"] is False
        assert app._scheduler.status()["plan_state"] == "STOPPED"
        assert app._runtime.read_ledger()["new_enabled"] is False
        assert app._scheduler_thread is None
    finally:
        if reopened is not None:
            reopened.close()
        else:
            bootstrap.close()
        lease.close()


def test_automatic_recovery_runs_synthetic_five_roles_without_order_acceptance(
    tmp_path: Path, monkeypatch,
):
    from test_runtime_chain import _snapshot_bytes

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    app = None
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        initialized = workbench.execute(
            "initialize_account", {"command_key": "five-role-recovery-init", "initial_cash": "90000.00"},
        )
        from test_paper_open_assembled import _config_payload
        configuration = _config_payload()
        configuration["model_account_id"] = initialized["account_id"]
        workbench.execute(
            "configure_account",
            {"command_key": "five-role-recovery-config", "configuration": configuration},
        )
        workbench.execute("assemble_account", {"command_key": "five-role-recovery-assemble"})
        # Configure the synthetic path before starting the real application
        # worker, so no normal active-plan dispatch can race this recovery test.
        start_scheduler = PaperApplication.start_scheduler
        monkeypatch.setattr(PaperApplication, "start_scheduler", lambda self: None)
        bootstrap.open_paper_application(command_key="five-role-recovery-open")
        app = bootstrap.paper_application
        assert bootstrap.start_paper_application(
            command_key="five-role-recovery-start",
        )["status"] == "STARTED"
        runtime = app._runtime
        runner = app._scheduler._runner
        runtime._ledger.clock.value = "2026-09-15T14:55:00+08:00"
        runtime._ledger.clock.commit_reading = runtime._ledger.clock
        reading = runtime._ledger.clock()
        start = reading.upper
        expiry = start + timedelta(minutes=10)
        task_expiry = expiry.isoformat()
        monkeypatch.setattr(team_role_fixtures, "NOW", (start + timedelta(seconds=2)).isoformat())
        monkeypatch.setattr(team_role_fixtures, "DONE", (start + timedelta(seconds=3)).isoformat())
        monkeypatch.setattr(team_role_fixtures, "TASK_EXPIRES", task_expiry)
        binding_at = start + timedelta(seconds=1)
        completion_readings = tuple(
            ClockReading(
                start + timedelta(seconds=4 + index * 2),
                start + timedelta(seconds=5 + index * 2),
                reading.origin,
            )
            for index in range(len(MODEL_ROLE_IDS))
        )
        team_store = TeamRecordStore(profile, profile_lease=lease)
        factory = team_runtime_fixtures._TeamFactory(
            team_store,
            binding_reading=ClockReading(binding_at, binding_at, reading.origin),
            completion_readings=completion_readings,
        )
        original_prepare = factory.prepare

        def prepare_with_dispatch_guard(*args, **kwargs):
            context = original_prepare(*args, **kwargs)
            router_owner = factory.router
            router_owner._check_news_dispatch = lambda: None
            original_complete = router_owner.complete_role

            def complete_role(role_id, request_id, messages, response_format):
                router_owner._check_news_dispatch()
                return original_complete(role_id, request_id, messages, response_format)

            router_owner.complete_role = complete_role
            return context

        factory.prepare = prepare_with_dispatch_guard
        runtime._decision_schema_version = 2
        runtime._automatic_permit_gate = app._intervention_gate
        runtime._team_runner_factory = factory
        runtime._team_record_store = team_store
        def valuation_resolver(instrument_ids, target_date):
            state = runtime._ledger.snapshot()
            marks = [{
                "instrument_id": instrument_id,
                "price": "10.00",
                "provider_id": "SOURCE_MARKS",
                "price_basis": "RAW",
                "event_time": target_date + "T14:54:00+08:00",
                "raw_row_digest": hashlib.sha256(instrument_id.encode()).hexdigest(),
            } for instrument_id in instrument_ids]
            unsigned = {
                "schema": "AQN-PAPER-VALUATION-MARKS/1",
                "account_id": state["account_id"],
                "ledger_version": state["version"],
                "target_date": target_date,
                "instrument_ids": list(instrument_ids),
                "marks": marks,
                "provider_id": "SOURCE_MARKS",
                "clock_origin": reading.origin,
            }
            raw = json.dumps(
                unsigned, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
            return {**unsigned, "digest": hashlib.sha256(raw).hexdigest()}

        runtime._valuation_resolver = valuation_resolver
        original_evidence = runtime._evidence

        def add_source_news(snapshot, instruments):
            evidence, refs = original_evidence(snapshot, instruments)
            for instrument_id in instruments:
                evidence_ref = "source-news:" + instrument_id
                evidence["entries"].append({
                    "evidence_ref": evidence_ref,
                    "kind": "NEWS_ANNOUNCEMENT",
                    "instrument_id": instrument_id,
                    "value": {
                        "status": "NO_EVENT",
                        "available_at": "2026-09-14T17:59:00+08:00",
                        "coverage_start": "2026-09-14",
                        "coverage_end": "2026-09-14",
                        "events": [],
                    },
                })
                refs += (evidence_ref,)
            return evidence, refs

        runtime._evidence = add_source_news
        snapshot = runtime.import_snapshot(
            _snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        app._spec = replace(app._spec, symbols=("600519.SH",))
        runner._spec = app._spec
        runner._snapshot_resolver = lambda _task: snapshot

        app.control("automatic-five-role-pause", "PAUSE")
        start_scheduler(app)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if runtime._ledger.snapshot()["new_enabled"] is True:
                break
            time.sleep(0.05)

        assert runtime._ledger.snapshot()["new_enabled"] is True, app.status()
        assert runtime._ledger.snapshot()["new_enabled"] is True
        assert runtime._ledger.snapshot().get("orders") == {}
        assert factory.router.external_calls == list(MODEL_ROLE_IDS)
        recovery_runs = [
            row for row in team_store.list_runs()
            if row.get("task_id", "").startswith("paper-recovery-")
        ]
        assert len(recovery_runs) == 1
        assert recovery_runs[0]["status"] == "COMPLETED"
        assert len(team_store.list_roles(recovery_runs[0]["run_id"])) == len(MODEL_ROLE_IDS) + 1
    finally:
        bootstrap.close()
        lease.close()
