"""Original inference owner cache isolation; marker objects grant nothing."""
from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_source_view import _future_task
from test_daily_scope_task import _due_tick, _request


def test_original_source_cache_keeps_scope_and_generation_separate(daily_preset_host, monkeypatch):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    inference = host.owner._inference_qualification
    _draft, task = _future_task(host)
    before = canonical(app._runtime._ledger.snapshot())
    root = inference._source_bucket()
    assert root is inference._source_rights
    marker = object()  # Cache identity only; never a SOURCE capability.
    root["CONTROLLED_CACHE_MARKER"] = marker
    arguments = dict(owner=market, resources=host.resources, application=app, task=task)
    with daily_scope_source_view(**arguments):
        selected = inference._source_bucket()
        assert selected is not root and selected == {}
        selected["CONTROLLED_SCOPE_MARKER"] = marker
        assert inference._source_bucket() is selected
    assert inference._source_bucket() is root
    assert root == {"CONTROLLED_CACHE_MARKER": marker}
    with daily_scope_source_view(**arguments):
        assert inference._source_bucket() is selected
        assert selected == {"CONTROLLED_SCOPE_MARKER": marker}
    later = _request(app._scheduler, _due_tick(app._scheduler))
    with daily_scope_source_view(**{**arguments, "task": later}):
        assert inference._source_bucket() is not selected
        assert inference._source_bucket() == {}
    with monkeypatch.context() as patch:
        patch.setattr(market, "_qualification_source_rights_generation",
                      market._qualification_source_rights_generation + 1)
        with daily_scope_source_view(**arguments):
            assert inference._source_bucket() is not selected
            assert inference._source_bucket() == {}
    inference.invalidate_active(clear_receipt=True)
    assert root == {} and inference._daily_scope_source_rights == {}
    assert inference._source_bucket() is root
    assert market._qualification_source_rights_issued == {}
    assert host.owner._published is None
    assert canonical(app._runtime._ledger.snapshot()) == before


def test_original_inference_scope_uses_task_and_keeps_all_source_uses_pending(daily_preset_host):
    from aq_next.daily_scope_adoption import _register_and_bind
    from aq_next.daily_scope_lineage import root_daily_scope_version
    from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
    from aq_next.data.paper_market_data import _AUDITED_PIT_SOURCE_RIGHTS_CATALOG
    from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal

    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    inference = host.owner._inference_qualification
    scheduler = app._scheduler
    _due_tick(scheduler)
    root = root_daily_scope_version(app.spec)
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store, account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id, parent_policy=root.policy,
        calendar_id=root.calendar_id, trading_days=root.trading_days,
        universe_id=root.universe_id, schedule=app.spec.schedule,
        proposals=_proposals(root.policy, calendar=_calendar_proposal(current_id=root.calendar_id),
                             universe=_universe_proposal(root.policy, current_id=root.universe_id)),
    )
    # Use the original App/Session-aware bind, so status is a genuine original
    # runtime read rather than a raw-Ledger-only fixture with a stale Session.
    _register_and_bind(app._runtime._ledger, draft.policy_draft.policy,
                       draft.policy_draft.calendar_id, draft.policy_draft.trading_days,
                       command_key="controlled-inference-scope-bind", application=app)
    scheduler.install_manifest("controlled-inference-scope-install", draft.schedule)
    task = _request(scheduler, _due_tick(scheduler))
    before = canonical(app._runtime._ledger.snapshot())
    assert dict(_AUDITED_PIT_SOURCE_RIGHTS_CATALOG) == {}
    root_probe = host.resources.model_qualification_probe_scope(
        application=app, profile_lease=host.lease, execution_policy=app.spec.policy,
    )
    with daily_scope_source_view(owner=market, resources=host.resources, application=app, task=task) as view:
        scope, policy = inference._model_probe_scope(
            host.resources, application=app, profile_lease=host.lease,
            execution_policy=app.spec.policy,
        )
        assert policy is view.spec.policy
        assert scope.symbols == tuple(sorted(view.spec.symbols))
        assert scope.universe_mode == root_probe.universe_mode
        assert scope.catalog_digest is None
        rows = inference._static_source_dependencies(
            host.resources, app._runtime, application=app, profile_lease=host.lease,
            execution_policy=app.spec.policy, issue_rights=True,
        )
        by_key = {row.key: row for row in rows}
        for key in ("market.pit.source_rights", "market.daily_facts.source_rights",
                    "market.daily_listing.source_rights"):
            assert by_key[key].reason_code == "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
            assert by_key[key].state == "NOT_READY"
        assert by_key["market.daily_financial.source_rights"].reason_code == (
            "PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING"
        )
        assert by_key["news.source_rights"].state != "VERIFIED"
        assert app.status()["runtime_qualification"]["state"] == "NOT_READY"
        view.assert_current()
    assert market._qualification_source_rights_issued == {}
    assert host.owner._published is None and inference._source_rights == {}
    assert canonical(app._runtime._ledger.snapshot()) == before
