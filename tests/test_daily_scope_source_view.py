"""Controlled original-owner scope reads; no Source, model or Paper UAT."""
from dataclasses import replace
from threading import Thread

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.daily_scope_source import (
    DailyScopeSourceViewError, _manual_source_local_validation_scope,
    current_daily_scope_source_view, daily_scope_manual_source_view,
    daily_scope_source_view, daily_source_selected_spec,
)
from aq_next.data import paper_market_data as market_module
from aq_next.data.paper_daily_source_consumer import (
    _context, _current_rights, daily_source_static_binding,
)
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_personal_manual_order import _enable, personal_manual_case
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal
from test_daily_scope_task import _due_tick, _install_future_scope, _request


def _view(host, task):
    return daily_scope_source_view(
        owner=host.resources.snapshot_resolver.__self__, resources=host.resources,
        application=host.application, task=task,
    )


def _future_task(host):
    scheduler = host.application._scheduler
    _due_tick(scheduler)
    _root, draft = _install_future_scope(host)
    return draft, _request(scheduler, _due_tick(scheduler))


def test_original_task_view_reads_future_scope_and_restores_thread_local_root(daily_preset_host):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    draft, task = _future_task(host)
    root = app.spec
    source_binding = daily_source_static_binding(market, root)
    ledger_before = canonical(app._runtime._ledger.snapshot())
    scheduler_before = app._scheduler._read_verified()["head"]
    issued_before = dict(market._qualification_source_rights_issued)
    assert daily_source_selected_spec(market) is root

    with _view(host, task) as view:
        assert current_daily_scope_source_view(market) is view
        with _manual_source_local_validation_scope(market):
            assert current_daily_scope_source_view(market) is view
        assert daily_source_selected_spec(market) is view.spec
        assert view.spec.policy is draft.policy_draft.policy
        assert view.spec.calendar_days == draft.schedule.trading_days
        assert view.root_spec is root and app.spec is root
        assert app._runtime._daily_research_spec is root
        assert market.symbols == root.symbols
        assert _context(market)[1] is view.spec
        assert _context(market)[3] == draft.schedule.trading_days
        assert daily_source_static_binding(market, root) == source_binding
        binding = daily_source_static_binding(market, view.spec)
        assert binding["daily_scope_binding_json"] == task.daily_scope_binding_json
        assert binding["calendar_id"] == draft.schedule.calendar_id
        assert not any((view.spec.model_ready, view.spec.real_data_ready,
                        view.spec.trusted_clock_ready, view.spec.paper_fill_ready))
        child = []
        thread = Thread(target=lambda: child.append((
            current_daily_scope_source_view(market), daily_source_selected_spec(market),
        )))
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive() and child == [(None, root)]

    assert current_daily_scope_source_view(market) is None
    assert daily_source_selected_spec(market) is root
    with pytest.raises(RuntimeError, match="CONTROLLED_BODY_FAILURE"):
        with _view(host, task):
            raise RuntimeError("CONTROLLED_BODY_FAILURE")
    assert current_daily_scope_source_view(market) is None
    assert canonical(app._runtime._ledger.snapshot()) == ledger_before
    assert app._scheduler._read_verified()["head"] == scheduler_before
    assert market._qualification_source_rights_issued == issued_before


def test_foreign_callback_generation_change_and_nested_view_do_not_gain_selection(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    _draft, task = _future_task(host)
    runtime = host.application._runtime
    market = host.resources.snapshot_resolver.__self__
    foreign_calls = []
    with monkeypatch.context() as patch:
        patch.setattr(runtime, "_daily_scope_task_validator", lambda _task: foreign_calls.append(_task))
        with pytest.raises(DailyScopeSourceViewError) as rejected:
            with _view(host, task):
                pytest.fail("foreign callback must be refused")
        assert rejected.value.code == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
    assert foreign_calls == []
    with _view(host, task) as view:
        with pytest.raises(DailyScopeSourceViewError):
            with _view(host, task):
                pytest.fail("nested selection must be refused")
        with monkeypatch.context() as patch:
            patch.setattr(market, "_qualification_source_rights_generation",
                          market._qualification_source_rights_generation + 1)
            with pytest.raises(DailyScopeSourceViewError):
                view.assert_current()
        view.assert_current()
    with pytest.raises(DailyScopeSourceViewError):
        view.assert_current()
    assert current_daily_scope_source_view(market) is None


def test_original_readiness_invalidation_keeps_data_selection_without_granting_readiness(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    _draft, task = _future_task(host)
    prior = app.spec
    ledger_before = canonical(app._runtime._ledger.snapshot())
    with _view(host, task) as view:
        before_binding = daily_source_static_binding(market, view.spec)
        app._invalidate_runtime_readiness()
        assert app.spec is not prior and app.spec == prior
        view.assert_current()
        assert daily_source_selected_spec(market) is view.spec
        assert daily_source_static_binding(market, view.spec) == before_binding
        assert _context(market)[1] is view.spec
        assert not any((app.spec.model_ready, app.spec.real_data_ready,
                        app.spec.trusted_clock_ready, app.spec.paper_fill_ready))
    assert daily_source_selected_spec(market) is app.spec
    assert market._qualification_source_rights_issued == {}
    assert canonical(app._runtime._ledger.snapshot()) == ledger_before


def test_scoped_source_requests_keep_original_factory_hold_and_detail_limit(daily_preset_host):
    from aq_next.data.paper_daily_financial_source import _verify_request as financial_verify
    from aq_next.data.paper_daily_listing_source import _verify_listing_request as listing_verify
    from aq_next.data.paper_daily_source_rights import _verify_request as daily_verify

    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    scheduler = app._scheduler
    _due_tick(scheduler)
    root = root_daily_scope_version(app.spec)
    symbols = ("000001.SZ", "000002.SZ", "000003.SZ", "600000.SH", "600001.SH",
               "600002.SH", "688001.SH", "688002.SH", "688003.SH")
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store, account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id, parent_policy=root.policy,
        calendar_id=root.calendar_id, trading_days=root.trading_days,
        universe_id=root.universe_id, schedule=app.spec.schedule,
        proposals=_proposals(
            root.policy, calendar=_calendar_proposal(current_id=root.calendar_id),
            universe=_universe_proposal(root.policy, current_id=root.universe_id, items=symbols),
        ),
    )
    _register_and_bind(app._runtime._ledger, draft.policy_draft.policy,
                       draft.policy_draft.calendar_id, draft.policy_draft.trading_days,
                       command_key="controlled-source-view-nine-bind")
    scheduler.install_manifest("controlled-source-view-nine-schedule", draft.schedule)
    task = _request(scheduler, _due_tick(scheduler))
    assert dict(market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG) == {}
    before = canonical(app._runtime._ledger.snapshot())

    def request(spec, purpose):
        # Digests are explicit controlled request data, never qualification.
        raw, selected = market._qualification_rights_binding(
            resources=host.resources, application=app, profile_lease=host.lease,
            execution_policy=spec.policy, configuration_digest=spec.account_configuration_digest,
            resource_binding_digest="1" * 64, qualified_scope_digest="2" * 64,
            symbols=spec.symbols, purpose=purpose,
        )
        return {**raw, "symbols": selected}

    with _view(host, task) as view:
        for spec in (app.spec, view.spec):
            for purpose, verify in (("DAILY_PAPER_FACTS", daily_verify),
                                    ("MODEL_QUALIFICATION", daily_verify),
                                    ("DAILY_LISTING_FACTS", listing_verify),
                                    ("DAILY_FINANCIAL_INPUT", financial_verify)):
                assert isinstance(verify(market, request(spec, purpose)), dict)
        assert market._validate_scoped_symbols(symbols[:8]) == symbols[:8]
        with pytest.raises(market_module.PaperMarketDataError) as limit:
            market._validate_scoped_symbols(symbols)
        assert limit.value.code == "PAPER_DATA_SYMBOL_SCOPE_INVALID"
        instruments = tuple(sorted("CN." + value.split(".")[1] + "." + value.split(".")[0]
                                   for value in symbols))
        with pytest.raises(market_module.PaperMarketDataError) as missing:
            _current_rights(market, view.spec, instruments)
        assert missing.value.code == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
        assert market.issue_qualification_source_rights(
            resources=host.resources, application=app, profile_lease=host.lease,
            execution_policy=view.spec.policy,
            configuration_digest=app.spec.account_configuration_digest,
            resource_binding_digest="1" * 64, qualified_scope_digest="2" * 64,
            symbols=symbols, purpose="DAILY_PAPER_FACTS",
        ) is None
        assert market.last_qualification_source_rights_error == "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
    assert market._qualification_source_rights_issued == {}
    assert canonical(app._runtime._ledger.snapshot()) == before


def test_manual_source_local_validation_scope_rechecks_all_boundaries(
    personal_manual_case, monkeypatch,
):
    case = personal_manual_case
    _enable(case)
    app, resources, market = case.app, case.resources, case.market
    with _manual_source_local_validation_scope(market):
        assert current_daily_scope_source_view(market) is None

    with daily_scope_manual_source_view(
        owner=market, resources=resources, application=app,
    ) as view:
        calls = []
        original_assert_current = type(view).assert_current

        def tracked_assert_current(selected_view, **kwargs):
            if selected_view is view:
                calls.append("full")
            return original_assert_current(selected_view, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(type(view), "assert_current", tracked_assert_current)
            with _manual_source_local_validation_scope(market):
                assert calls == ["full"]
                assert current_daily_scope_source_view(market) is view
                assert current_daily_scope_source_view(market) is view
                child = []
                thread = Thread(target=lambda: child.append(
                    current_daily_scope_source_view(market),
                ))
                thread.start()
                thread.join(timeout=5)
                assert not thread.is_alive() and child == [None]
                assert calls == ["full"]
            assert calls == ["full", "full"]

            with pytest.raises(RuntimeError, match="CONTROLLED_LOCAL_VALIDATION_FAILURE"):
                with _manual_source_local_validation_scope(market):
                    raise RuntimeError("CONTROLLED_LOCAL_VALIDATION_FAILURE")
            assert calls == ["full"] * 4

            owner_generation = market._qualification_source_rights_generation
            with _manual_source_local_validation_scope(market):
                with monkeypatch.context() as generation_patch:
                    generation_patch.setattr(
                        market, "_qualification_source_rights_generation",
                        owner_generation + 1,
                    )
                    with pytest.raises(DailyScopeSourceViewError):
                        current_daily_scope_source_view(market)
            assert calls == ["full"] * 6

            qualification = resources._runtime_qualification_owner
            with _manual_source_local_validation_scope(market):
                with monkeypatch.context() as revoke_patch:
                    revoke_patch.setattr(qualification, "_revoked", True)
                    with pytest.raises(DailyScopeSourceViewError):
                        current_daily_scope_source_view(market)
            assert calls == ["full"] * 8

            with pytest.raises(DailyScopeSourceViewError):
                with monkeypatch.context() as spec_patch:
                    with _manual_source_local_validation_scope(market):
                        spec_patch.setattr(
                            app, "_spec",
                            replace(app._spec, account_configuration_digest="0" * 64),
                        )
            assert calls == ["full"] * 10
