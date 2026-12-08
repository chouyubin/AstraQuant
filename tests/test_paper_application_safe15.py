from __future__ import annotations

from datetime import datetime, timezone
from threading import Event, RLock, Thread
from types import SimpleNamespace

import pytest

from aq_next.paper_application import (
    PaperApplication,
    PaperApplicationError,
    _validate_spec,
    spec_from_account_configuration,
)
from aq_next.persistence.ledger import ClockReading, LedgerError


def test_config5_spec_rebuilds_v7_but_direct_validation_stays_closed():
    from test_paper_account_config_v5 import _body, _derive5

    body = _body(_derive5())
    spec = spec_from_account_configuration(
        body,
        model_grant_id=body["model_grant_id"],
        model_grant_version=body["model_grant_version"],
        model_account_id=body["model_account_id"],
        model_name=body["model_name"],
        model_provider_id=body["model_provider_id"],
    )
    assert spec.policy.manifest()["implementation"] == "paper-default-policy/7"
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_POLICY_TYPE_INVALID"):
        _validate_spec(spec)
    _validate_spec(spec, allow_config5_policy=True)


def test_config5_assembled_application_restores_team_runtime_schema2(tmp_path, monkeypatch):
    import test_paper_account_config_v4 as config4_fixtures
    import test_paper_account_config_v5 as config5_fixtures

    minimal = config4_fixtures._minimal(
        data_binding_id="CONTROLLED_SOURCE_FIXTURE",
        max_position_lots=2,
        max_cash_fraction="0.30",
        simulation_closeout_policy_id=(
            "PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE@1"
        ),
    )
    manifest = config5_fixtures._manifest(
        symbols=minimal["symbols"],
        days=minimal["trading_days"],
        sources=[config4_fixtures._SOURCE_ID],
    )
    minimal["execution_bundle"] = {
        "schema": config5_fixtures.config.EXECUTION_BUNDLE_SCHEMA,
        "policy_manifest": manifest,
    }
    opened = config4_fixtures._configured_self_selected_runtime(
        tmp_path / "assembled-config5", monkeypatch, minimal_request=minimal
    )
    try:
        app = opened["bootstrap"].paper_application
        assert opened["saved"]["schema"] == config5_fixtures.config.SCHEMA_V5
        assert app is not None
        assert app._spec.policy.manifest()["implementation"] == "paper-default-policy/7"
        assert app._runtime._decision_schema_version == 2
        assert opened["resources"].paper_fill_ready is False
        assert app.status()["status"] == "NOT_READY"
    finally:
        opened["bootstrap"].close()
        opened["lease"].close()


def test_assembled_config4_safe_identity_uses_existing_session_binding(tmp_path, monkeypatch):
    from test_paper_account_config_v4 import _assembled_config4
    from aq_next.research.team_runtime import trusted_runtime_identity

    profile = tmp_path / "assembled-config4"
    bootstrap, lease, workbench, _saved, _derived = _assembled_config4(profile, monkeypatch)
    try:
        assert not (profile / "paper-profile.json").exists()
        workbench.execute("open_paper_application", {"command_key": "safe15-open-v4"})
        app = bootstrap.paper_application
        assert app is not None
        metadata = app._runtime._session_metadata
        identity = app._safe15_identity()
        assert identity["profile_id"] == trusted_runtime_identity(metadata)["profile_id"]
        assert identity["configuration_digest"] == metadata["configuration_digest"]
        assert identity["account_configuration_digest"] == metadata["configuration_digest"]
    finally:
        bootstrap.close()
        lease.close()


def test_scheduler_samples_safe15_before_synchronous_research_tick():
    order: list[object] = []
    stopped = Event()
    point = datetime(2026, 10, 4, 9, 0, tzinfo=timezone.utc)
    reading = ClockReading(point, point, "CONTROLLED_SAFE15_PUMP")

    class Wake:
        def wait(self, _timeout):
            return None

        def clear(self):
            return None

    fake = SimpleNamespace(
        _scheduler_stop=stopped,
        _scheduler_wake=Wake(),
        _host_recovery_pending=lambda: False,
        _ensure_host_recovery_current=lambda: {"validated": True},
        _queue_source_refresh_worker_wake=lambda _reading: None,
        _close_research_quiesced=False,
        _process_pending_fills=lambda: order.append("fills"),
        _risk_settlement_tick=lambda **_kwargs: order.append("settlement"),
        _risk_next_day_recheck=lambda: order.append("next-day"),
        _runtime=SimpleNamespace(_ledger=SimpleNamespace(clock=lambda: reading)),
        _safe15_observe_due=lambda sample: order.append(("safe15", sample)),
        _spec=SimpleNamespace(universe_mode=None, research_mode=None, trusted_clock_ready=True),
        _scheduler=SimpleNamespace(),
        _lock=RLock(),
        _risk_components=None,
        _scheduler_error=None,
    )
    fake._scheduler_iteration_body_impl = (
        PaperApplication._scheduler_iteration_body_impl.__get__(
            fake, PaperApplication,
        )
    )

    def tick(_clock):
        order.append("tick")
        stopped.set()

    fake.tick = tick
    PaperApplication._scheduler_loop(fake)
    assert order == [
        "fills",
        "settlement",
        "next-day",
        ("safe15", reading),
        "tick",
    ]


def test_pause_queued_during_io_invalidates_safe_commit_epoch(tmp_path, monkeypatch):
    from test_paper_account_config_v4 import _assembled_config4

    profile = tmp_path / "pause-during-safe-io"
    bootstrap, lease, workbench, _saved, _derived = _assembled_config4(profile, monkeypatch)
    failure: list[BaseException] = []
    try:
        workbench.execute("open_paper_application", {"command_key": "safe15-open-pause"})
        app = bootstrap.paper_application
        assert app is not None
        epoch = app._intervention_gate.observation_epoch()
        assert epoch is not None
        with app._lock:
            worker = Thread(
                target=lambda: _capture_failure(
                    failure, app.control, "safe15-pause-during-io", "PAUSE"
                ),
                daemon=True,
            )
            worker.start()
            # intervention_scope increments the epoch/pending count before
            # control waits for the application lock held by this thread.
            for _ in range(200):
                if app._intervention_gate.observation_epoch() is None:
                    break
                Event().wait(0.005)
            assert app._intervention_gate.observation_epoch() is None
            with pytest.raises(LedgerError, match="AUTO_RESEARCH_SUPERSEDED"):
                with app._intervention_gate.observation_commit_context(epoch):
                    pass
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert failure == []
        assert app._scheduler.status()["plan_state"] == "PAUSED"
    finally:
        bootstrap.close()
        lease.close()


def _capture_failure(errors, function, *args):
    try:
        function(*args)
    except BaseException as exc:  # keep the worker's result visible to pytest
        errors.append(exc)
