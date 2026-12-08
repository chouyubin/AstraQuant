"""Focused task-local probe-scope bindings; no Source, model or Paper UAT."""
from dataclasses import replace
import hashlib

import pytest

from aq_next.contracts import digest
from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.data.paper_daily_source_consumer import _daily_source_scope_symbols
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    PaperRuntimeResources,
)
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal
from test_daily_scope_task import _due_tick, _request, _scheduler_state_snapshot


_SELECTED_SYMBOLS = (
    "000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ", "000005.SZ",
    "000006.SZ", "688001.SH", "688002.SH", "688003.SH",
)


def _view(host, task):
    return daily_scope_source_view(
        owner=host.resources.snapshot_resolver.__self__,
        resources=host.resources,
        application=host.application,
        task=task,
    )


def _install_future_task(host, symbols):
    app = host.application
    root = root_daily_scope_version(app.spec)
    scheduler = app._scheduler
    _due_tick(scheduler)
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store,
        account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id,
        parent_policy=root.policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        universe_id=root.universe_id,
        schedule=app.spec.schedule,
        proposals=_proposals(
            root.policy,
            calendar=_calendar_proposal(current_id=root.calendar_id),
            universe=_universe_proposal(
                root.policy, current_id=root.universe_id, items=symbols,
            ),
        ),
    )
    _register_and_bind(
        app._runtime._ledger,
        draft.policy_draft.policy,
        draft.policy_draft.calendar_id,
        draft.policy_draft.trading_days,
        command_key="controlled-probe-scope-future-bind",
    )
    scheduler.install_manifest(
        "controlled-probe-scope-future-schedule", draft.schedule,
    )
    return draft, _request(scheduler, _due_tick(scheduler))


def _root_scope(host, **kwargs):
    app = host.application
    return PaperRuntimeResources.model_qualification_probe_scope(
        host.resources,
        application=app,
        profile_lease=host.lease,
        execution_policy=kwargs.pop("execution_policy", app.spec.policy),
        **kwargs,
    )


def _protected_state(host):
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    return {
        "ledger": canonical(app._runtime._ledger.snapshot()),
        "scheduler": _scheduler_state_snapshot(host),
        "source_rights": (
            dict(market._qualification_source_rights_issued),
            market._qualification_source_rights_generation,
        ),
        "qualification": (
            host.owner._published,
            host.owner._generation,
            host.owner._revoked,
            host.owner._retired,
        ),
        "root": (
            app.spec,
            app._runtime._daily_research_spec,
            app._account_configuration_digest,
            market.symbols,
            host.resources.runtime_qualification_binding()[
                "configuration_canonical_json"
            ],
        ),
        "model_and_root_readiness": (
            app.spec.model_ready,
            app.spec.real_data_ready,
            app.spec.trusted_clock_ready,
            app.spec.paper_fill_ready,
            app.spec.model_name,
        ),
    }


def test_durable_future_task_seals_selected_scope_with_root_identity(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    assert app._scheduler_thread is app._research_thread is None
    assert app.status()["status"] != "READY"
    draft, task = _install_future_task(host, _SELECTED_SYMBOLS)
    root = app.spec

    with _view(host, task) as view:
        assert view.spec.policy is draft.policy_draft.policy
        assert view.spec.policy is app._runtime._ledger.policies[
            view.spec.policy.policy_id
        ]
        first = PaperRuntimeResources.model_qualification_probe_scope(
            host.resources,
            application=app,
            profile_lease=host.lease,
            execution_policy=view.spec.policy,
            daily_scope_task=task,
        )
        second = PaperRuntimeResources.model_qualification_probe_scope(
            host.resources,
            application=app,
            profile_lease=host.lease,
            execution_policy=view.spec.policy,
            daily_scope_task=task,
        )

        selected_symbols = tuple(sorted(view.spec.symbols))
        assert selected_symbols == tuple(sorted(_SELECTED_SYMBOLS))
        assert len(first.symbols) == len(selected_symbols) == 9
        assert first == second
        assert first.universe_mode == "SELF_SELECTED"
        assert first.catalog_digest is None
        assert first.configuration_digest == root.account_configuration_digest
        assert first.resource_binding_digest == (
            PaperRuntimeResources.phase_selection_resources_scope_digest(
                host.resources,
                application=app,
                profile_lease=host.lease,
                execution_policy=root.policy,
            )
        )
        expected_scope_digest = digest({
            "schema": "AQN-PAPER-MODEL-QUALIFICATION-DAILY-SCOPE/1",
            "configuration_digest": root.account_configuration_digest,
            "resource_binding_digest": first.resource_binding_digest,
            "task_key": task.task_key,
            "policy": view.spec.policy.manifest(),
            "calendar_id": view.spec.calendar_id,
            "calendar_days": list(view.spec.calendar_days),
            "daily_scope_binding_json": task.daily_scope_binding_json,
            "symbols": list(selected_symbols),
        })
        assert first.qualified_scope_digest == expected_scope_digest
        selector = hashlib.sha256(
            (
                root.account_configuration_digest + expected_scope_digest
            ).encode("ascii")
        ).digest()
        assert first.probe_symbol == selected_symbols[
            int.from_bytes(selector[:8], "big") % len(selected_symbols)
        ]
        assert first.probe_symbol in first.symbols
        assert market.provider is None
        assert market._qualification_source_rights_issued == {}

    assert _root_scope(host).symbols == tuple(market.symbols)


def test_root_branch_stays_original_outside_and_inside_selected_view(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    root_symbols = tuple(market.symbols)
    assert root_symbols == tuple(app.spec.symbols)
    assert "600000.SH" not in _SELECTED_SYMBOLS
    _draft, task = _install_future_task(host, _SELECTED_SYMBOLS)
    root_outside = _root_scope(host)
    assert root_outside.symbols == root_symbols
    assert _daily_source_scope_symbols(
        market, app.spec, root_outside.symbols,
    ) == root_symbols

    with _view(host, task) as view:
        root_inside = _root_scope(host)
        assert root_inside == root_outside
        assert root_inside.symbols == root_symbols
        assert set(root_inside.symbols).isdisjoint(view.spec.symbols)
        selected = PaperRuntimeResources.model_qualification_probe_scope(
            host.resources,
            application=app,
            profile_lease=host.lease,
            execution_policy=view.spec.policy,
            daily_scope_task=task,
        )
        assert selected.symbols == tuple(sorted(view.spec.symbols))
        assert len(selected.symbols) == 9
        assert selected.qualified_scope_digest != root_inside.qualified_scope_digest
        assert _daily_source_scope_symbols(
            market, view.spec, selected.symbols,
        ) == selected.symbols
        with pytest.raises(PaperMarketDataError) as detail_limit:
            market._validate_scoped_symbols(selected.symbols)
        assert detail_limit.value.code == "PAPER_DATA_SYMBOL_SCOPE_INVALID"

    assert _root_scope(host) == root_outside
    assert tuple(market.symbols) == root_symbols


def test_missing_foreign_replaced_and_stale_views_refuse_without_mutation(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    runtime = app._runtime
    _draft, task = _install_future_task(host, _SELECTED_SYMBOLS)
    before = _protected_state(host)

    with pytest.raises(PaperRuntimeResourceError) as missing:
        _root_scope(host, daily_scope_task=task)
    assert missing.value.code == "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED"

    with _view(host, task) as view:
        valid = PaperRuntimeResources.model_qualification_probe_scope(
            host.resources,
            application=app,
            profile_lease=host.lease,
            execution_policy=view.spec.policy,
            daily_scope_task=task,
        )
        assert valid.symbols == tuple(sorted(view.spec.symbols))

        foreign_calls = []
        with monkeypatch.context() as patch:
            patch.setattr(
                runtime,
                "_daily_scope_task_validator",
                lambda _task: foreign_calls.append(_task),
            )
            with pytest.raises(PaperRuntimeResourceError):
                PaperRuntimeResources.model_qualification_probe_scope(
                    host.resources,
                    application=app,
                    profile_lease=host.lease,
                    execution_policy=view.spec.policy,
                    daily_scope_task=task,
                )
        assert foreign_calls == []

        substituted = replace(task, task_key=task.task_key + "-foreign")
        with pytest.raises(PaperRuntimeResourceError):
            PaperRuntimeResources.model_qualification_probe_scope(
                host.resources,
                application=app,
                profile_lease=host.lease,
                execution_policy=view.spec.policy,
                daily_scope_task=substituted,
            )
        with pytest.raises(PaperRuntimeResourceError):
            PaperRuntimeResources.model_qualification_probe_scope(
                host.resources,
                application=app,
                profile_lease=host.lease,
                execution_policy=app.spec.policy,
                daily_scope_task=task,
            )
        with monkeypatch.context() as patch:
            patch.setattr(
                market,
                "_qualification_source_rights_generation",
                market._qualification_source_rights_generation + 1,
            )
            with pytest.raises(PaperRuntimeResourceError):
                PaperRuntimeResources.model_qualification_probe_scope(
                    host.resources,
                    application=app,
                    profile_lease=host.lease,
                    execution_policy=view.spec.policy,
                    daily_scope_task=task,
                )
        with monkeypatch.context() as patch:
            patch.setattr(host.owner, "_revoked", True)
            with pytest.raises(PaperRuntimeResourceError):
                PaperRuntimeResources.model_qualification_probe_scope(
                    host.resources,
                    application=app,
                    profile_lease=host.lease,
                    execution_policy=view.spec.policy,
                    daily_scope_task=task,
                )

    with pytest.raises(PaperRuntimeResourceError) as stale:
        _root_scope(host, daily_scope_task=task)
    assert stale.value.code == "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED"

    assert _protected_state(host) == before
    assert not any((
        app.spec.model_ready,
        app.spec.real_data_ready,
        app.spec.trusted_clock_ready,
        app.spec.paper_fill_ready,
    ))
    assert market.provider is None
