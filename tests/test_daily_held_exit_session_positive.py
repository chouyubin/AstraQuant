"""CONTROLLED positive held-lot Session recovery through original owners."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

import aq_next.data.paper_market_data as market_data
import aq_next.daily_scope_adoption as adoption
import aq_next.paper_application as application_module
import aq_next.paper_runtime_resources as resources_module
import test_daily_scope_order as scope_order_helpers
from aq_next.account_catalog import AccountCatalog
from aq_next.data.source_settings import DataSourceSettings
from aq_next.daily_scope_exit_archive import archive_daily_held_exit_binding
from aq_next.daily_scope_exit_preparation import (
    EXIT_BIND_COMMAND_PREFIX,
    build_daily_held_exit_version_drafts_from_lots,
)
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.daily_scope_session import (
    DailyScopeSessionRecoveryError,
    _commit_daily_scope_session_recovery,
)
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import inspect_account_configuration, save_account_configuration
from aq_next.paper_application import PaperApplicationError, spec_from_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_session import PaperSessionStore, _ledger_binding
from aq_next.persistence.ledger import PaperLedgerStore
from test_daily_account_config import request as daily_configuration
from test_daily_scope_account_holdings import FUTURE_UNIVERSE, _create_held_lot
from test_daily_scope_order import ControlledClock, _publish_universe_scope
from test_daily_scope_parent_session import _consume_original_risk_preset
from test_daily_scope_session import _prepare
from test_paper_application_config6_static_open import (
    _assert_profile_unchanged,
    _profile_observation,
)
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support


def _create_positive_lot_before_session(tmp_path, monkeypatch):
    catalog = AccountCatalog(tmp_path / "held-exit-positive-catalog")
    account = catalog.create_account(
        name="CONTROLLED held exit positive recovery",
        initial_cash="100000.00",
        command_key="controlled-held-exit-positive-account-create",
    )
    profile = catalog.profile_path(account["account_id"])
    lease = _lease_support.open_for(profile)
    DataSourceSettings(profile, profile_lease=lease).save(
        {"provider_id": "EFINANCE", "timeout": 7},
    )
    route, _config = _controlled_model_binding(profile, profile_lease=lease)
    routes = [
        {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
        for role in scope_order_helpers.MODEL_ROLE_IDS
    ]
    payload = daily_configuration(account["account_id"], routes=routes)
    payload["data_binding_id"] = "EFINANCE"
    save_account_configuration(
        profile,
        profile_lease=lease,
        command_key="controlled-held-exit-positive-config",
        configuration=payload,
    )
    configuration = inspect_account_configuration(profile)["configuration"]
    spec = spec_from_account_configuration(
        configuration,
        **{
            name: configuration[name]
            for name in (
                "model_grant_id",
                "model_grant_version",
                "model_account_id",
                "model_name",
                "model_provider_id",
            )
        },
    )
    clock = ControlledClock()
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={spec.policy.policy_id: spec.policy},
        calendars={spec.calendar_id: tuple(spec.calendar_days)},
        profile_lease=lease,
        clock=clock,
    )
    ledger.bind_execution_policy(
        "controlled-held-exit-positive-root-bind",
        ledger.snapshot()["version"],
        policy=spec.policy,
        calendar_id=spec.calendar_id,
        calendar_days=tuple(spec.calendar_days),
    )
    ledger.control(
        "controlled-held-exit-positive-root-resume",
        ledger.snapshot()["version"],
        "resume",
    )

    # The existing order helper uses the original Ledger ACCEPT/FILL API.  It
    # runs before the first Session; assembly below anchors that actual book.
    held = _create_held_lot(SimpleNamespace(spec=spec, ledger=ledger, clock=clock))
    state = ledger.snapshot()
    assert len([lot for lot in state["lots"] if lot["quantity"] > 0]) == 1

    assembly = assemble_account_siblings(
        profile,
        lease,
        command_key="controlled-held-exit-positive-assembly",
    )
    assert assembly["status"] == "ASSEMBLED"
    session = PaperSessionStore.open(
        profile,
        profile_lease=lease,
        configuration_digest=configuration["digest"],
    )
    metadata = session.verify_context(
        ledger_state=state,
        strategy_version=spec.strategy_version,
        jobs_path=profile / "jobs.sqlite3",
    )
    assert metadata["ledger_binding_hash"] == _ledger_binding(state)

    # Keep runtime resources controlled. Any provider/model attempt fails at
    # its existing injected boundary before it can perform external I/O.
    clock.value = "2026-11-04T16:30:00+08:00"
    monkeypatch.setattr(resources_module, "WindowsNtpClock", lambda **_kwargs: clock)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("controlled held-exit recovery must not use a provider or model")

    monkeypatch.setattr(market_data.EfinanceAshareProvider, "__init__", forbidden)
    monkeypatch.setattr(market_data.AkshareAshareProvider, "__init__", forbidden)
    monkeypatch.setattr(market_data.ObservedPaperMarketData, "probe", forbidden)
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)

    original_open = application_module.open_assembled_paper_application

    def static_open(**kwargs):
        kwargs["auto_tick"] = False
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)
    bootstrap = create_bootstrap_application(profile, lease)
    bootstrap.open_paper_application(command_key="controlled-held-exit-positive-open")
    bootstrap.bind_execution_policy(
        command_key="controlled-held-exit-positive-root-bind",
    )
    assert bootstrap.paper_application._runtime._session_store.load_control_receipt(
        action="BIND_EXECUTION_POLICY",
        control_key="controlled-held-exit-positive-root-bind",
    ) is not None
    return profile, lease, held, bootstrap


def test_positive_held_lot_exit_bind_recovers_only_original_session_control(tmp_path, monkeypatch):
    profile, lease, held_order, bootstrap = _create_positive_lot_before_session(
        tmp_path, monkeypatch,
    )
    reopened = None
    bootstrap_closed = False
    try:
        app = bootstrap.paper_application
        resources = bootstrap._paper_resources
        ledger = app._runtime._ledger
        session = app._runtime._session_store
        scheduler = app._scheduler
        store = resources.snapshot_store

        # Publish a controlled future universe through the original App, Ledger,
        # SnapshotStore and Scheduler owners, preserving the existing calendar.
        original_bind = scope_order_helpers._register_and_bind

        def bind_through_app(
            actual_ledger, policy, calendar_id, trading_days, *, command_key,
        ):
            return original_bind(
                actual_ledger,
                policy,
                calendar_id,
                trading_days,
                command_key=command_key,
                application=app,
            )

        monkeypatch.setattr(scope_order_helpers, "_register_and_bind", bind_through_app)
        scope_order_env = SimpleNamespace(
            ledger=ledger,
            scheduler=scheduler,
            store=store,
            spec=app.spec,
        )
        _publish_universe_scope(
            scope_order_env,
            items=FUTURE_UNIVERSE,
            command_key="controlled-held-exit-positive-universe",
            version_hex="f",
        )
        lineage = read_daily_scope_lineage(
            scheduler=scheduler, ledger=ledger, store=store, root_spec=app.spec,
        )
        assert "600000.SH" not in lineage.current.symbols
        assert lineage.current.calendar_id == lineage.root.calendar_id
        assert lineage.current.trading_days == lineage.root.trading_days

        approved_risk, _workspace = _consume_original_risk_preset(app, resources)
        assert ledger.snapshot()["policy_bindings"][approved_risk.policy_id]
        from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy
        from aq_next.paper_account_config import _preset_policy_risk_terms

        current_risk = lineage.current.policy
        if (_preset_policy_risk_terms(approved_risk.manifest())
                != _preset_policy_risk_terms(current_risk.manifest())):
            current_risk = _rebuild_daily_scope_risk_policy(
                lineage.current, approved_risk, root_policy=app.spec.policy,
            )
            adoption._register_and_bind(
                ledger,
                current_risk,
                lineage.current.calendar_id,
                lineage.current.trading_days,
                command_key="controlled-held-exit-positive-risk-projection",
                application=app,
            )
        assert ledger.snapshot()["policy_bindings"][current_risk.policy_id]

        from aq_next.daily_scope_exit import resolve_daily_scope_held_exit_contexts

        held_context = resolve_daily_scope_held_exit_contexts(
            ledger=ledger,
            scheduler=scheduler,
            snapshot_store=store,
            root_spec=app.spec,
            reading=ledger.clock(),
        )
        assert len(held_context.lots) == 1
        assert held_context.account_context.reference_trading_day == "2026-11-04"
        lot = held_context.lots[0]
        assert lot.quantity > 0
        assert lot.originating_order_id == held_order[1]
        assert lot.originating_order_id in ledger.snapshot()["orders"]
        assert lot.lot_id not in ledger.snapshot()["orders"]
        assert lot.originating_fill_number == 1
        assert lot.originating_fill_quantity >= lot.quantity

        versions = build_daily_held_exit_version_drafts_from_lots(
            root_spec=app.spec,
            scope=held_context.account_context.scope,
            lots=held_context.lots,
            current_risk_policy=current_risk,
        )
        assert len(versions) == 1
        version = versions[0]
        assert version.origin_order_ids == (held_order[1],)
        archive = archive_daily_held_exit_binding(
            store,
            account_id=app.spec.account_id,
            configuration_digest=app.spec.account_configuration_digest,
            scope_id=held_context.account_context.scope.scope_id,
            origin_order_ids=version.origin_order_ids,
            execution_policy=version.policy,
            trading_days=held_context.account_context.scope.trading_days,
        )
        command_key = EXIT_BIND_COMMAND_PREFIX + archive.binding_id.removeprefix(
            "daily-held-exit-binding-"
        )

        before_bind = deepcopy(ledger.snapshot())
        session_head = session._read_verified()[2]
        original_record = PaperSessionStore.record_control

        def interrupt_exit_record(self, *, action, control_key, receipt, ledger_state):
            if action == "BIND_EXECUTION_POLICY" and control_key == command_key:
                raise RuntimeError("CONTROLLED_HELD_EXIT_SESSION_RECORD_FAILURE")
            return original_record(
                self,
                action=action,
                control_key=control_key,
                receipt=receipt,
                ledger_state=ledger_state,
            )

        monkeypatch.setattr(PaperSessionStore, "record_control", interrupt_exit_record)
        with pytest.raises(PaperApplicationError) as failure:
            adoption._register_and_bind(
                ledger,
                version.policy,
                held_context.account_context.scope.calendar_id,
                held_context.account_context.scope.trading_days,
                command_key=command_key,
                application=app,
            )
        assert failure.value.code == "PAPER_APPLICATION_BIND_SESSION_INVALID"
        monkeypatch.setattr(PaperSessionStore, "record_control", original_record)

        pending = deepcopy(ledger.snapshot())
        assert ledger.command_receipt(command_key)["status"] == "COMMITTED"
        assert session.load_control_receipt(
            action="BIND_EXECUTION_POLICY", control_key=command_key,
        ) is None
        for field in before_bind.keys() - {"version", "policy_bindings", "calendar_bindings"}:
            assert pending[field] == before_bind[field], field
        scheduler_before = deepcopy(scheduler._read_verified())
        observation = _profile_observation(profile, lease)

        plan = _prepare(app, resources)
        assert plan is not None
        assert plan.control_present is False
        assert plan.command_key == command_key
        assert plan.scope_id == held_context.account_context.scope.scope_id
        assert session._read_verified()[2] == session_head
        assert scheduler._read_verified() == scheduler_before
        _assert_profile_unchanged(profile, lease, observation)

        outcome = _commit_daily_scope_session_recovery(plan)
        assert outcome["status"] == "SESSION_BINDING_RECONCILED"
        assert outcome["control_created"] is True
        assert outcome["command_key"] == command_key
        assert session.load_control_receipt(
            action="BIND_EXECUTION_POLICY", control_key=command_key,
        ) == plan.receipt
        assert ledger.snapshot() == pending
        assert scheduler._read_verified() == scheduler_before
        assert resources.model_ready is False
        assert resources.data_ready is False
        assert resources.paper_fill_ready is False
        assert not resources.snapshot_resolver.__self__._qualification_source_rights_issued
        assert _prepare(app, resources) is None

        session_bytes = session.path.read_bytes()
        with pytest.raises(DailyScopeSessionRecoveryError) as stale:
            _commit_daily_scope_session_recovery(plan)
        assert stale.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
        assert session.path.read_bytes() == session_bytes
        assert ledger.snapshot() == pending
        assert scheduler._read_verified() == scheduler_before

        bootstrap.close()
        bootstrap_closed = True
        lease.assert_owner()
        reopened = create_bootstrap_application(profile, lease)
        status = reopened.open_paper_application(
            command_key="controlled-held-exit-positive-cold-open",
        )
        actual = reopened.paper_application
        current_resources = reopened._paper_resources
        assert status["status"] == "NOT_READY"
        assert actual._runtime._ledger.snapshot() == pending
        assert actual._runtime._session_store.load_control_receipt(
            action="BIND_EXECUTION_POLICY", control_key=command_key,
        ) == plan.receipt
        meta, _rows, _head, _previous = actual._runtime._session_store._read_verified()
        assert meta["ledger_binding_hash"] == _ledger_binding(pending)
        assert actual._scheduler._read_verified() == scheduler_before
        cold_lineage = read_daily_scope_lineage(
            scheduler=actual._scheduler,
            ledger=actual._runtime._ledger,
            store=current_resources.snapshot_store,
            root_spec=actual.spec,
        )
        assert cold_lineage.current.scope_id == held_context.account_context.scope.scope_id
        assert not current_resources.model_ready
        assert not current_resources.data_ready
        assert not current_resources.paper_fill_ready
        assert not current_resources.snapshot_resolver.__self__._qualification_source_rights_issued
    finally:
        if reopened is not None:
            reopened.close()
        if not bootstrap_closed:
            bootstrap.close()
        _lease_support.clear()
