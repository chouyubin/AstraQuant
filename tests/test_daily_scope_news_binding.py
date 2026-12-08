"""Task-scoped disclosure binding is not registration or SOURCE permission."""
import pytest

from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.data.equity_disclosures import DisclosureCoverageError, EquityDisclosureProviderRegistry
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_source_view import _future_task


def test_original_news_binding_selects_task_but_missing_source_stays_unissued(daily_preset_host):
    host = daily_preset_host
    app = host.application
    resources = host.resources
    market = resources.snapshot_resolver.__self__
    registry = resources.equity_disclosure_registry
    assert type(registry) is EquityDisclosureProviderRegistry
    _draft, task = _future_task(host)
    before = canonical(app._runtime._ledger.snapshot())
    issued_before = dict(registry._static_model_rights_issued)

    def request(policy, *, selected_task=None):
        kwargs = {} if selected_task is None else {"daily_scope_task": selected_task}
        scope = resources.model_qualification_probe_scope(
            application=app, profile_lease=host.lease, execution_policy=policy, **kwargs,
        )
        return dict(
            resources=resources, application=app, profile_lease=host.lease,
            execution_policy=policy, configuration_digest=scope.configuration_digest,
            resource_binding_digest=scope.resource_binding_digest,
            qualified_scope_digest=scope.qualified_scope_digest,
            symbols=scope.symbols, purpose="MODEL_QUALIFICATION",
        )

    with daily_scope_source_view(owner=market, resources=resources, application=app, task=task) as view:
        selected = request(view.spec.policy, selected_task=task)
        runtime, scope = registry._validate_static_model_rights_binding(**selected)
        assert runtime is app._runtime and scope.symbols == tuple(sorted(view.spec.symbols))
        owner = resources._runtime_qualification_owner
        generation = owner._generation
        try:
            # Counter-only integration with the original sealed scope factory;
            # this neither calls publish() nor creates a model/SOURCE receipt.
            owner._generation += 1
            assert request(view.spec.policy, selected_task=task) == selected
            assert registry._validate_static_model_rights_binding(**selected)[1] == scope
        finally:
            owner._generation = generation
        assert registry.issue_static_model_qualification_rights(**selected) is None
        root = request(app.spec.policy)
        assert registry._validate_static_model_rights_binding(**root)[1].symbols == app.spec.symbols
        with pytest.raises(DisclosureCoverageError):
            registry._validate_static_model_rights_binding(
                **{**selected, "qualified_scope_digest": root["qualified_scope_digest"]},
            )
    with pytest.raises(DisclosureCoverageError):
        registry._validate_static_model_rights_binding(**selected)
    assert registry._static_model_rights_issued == issued_before
    assert market._qualification_source_rights_issued == {}
    assert host.owner._published is None
    assert canonical(app._runtime._ledger.snapshot()) == before
