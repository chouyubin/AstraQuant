"""CONTROLLED daily source-publication binding checks; no product readiness."""

from __future__ import annotations

import pytest

from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    PaperRuntimeResources,
)
from aq_next.data.paper_market_data import ObservedPaperMarketData

from test_paper_daily_source_rights import daily_source
from test_paper_runtime_qualification import runtime


@pytest.fixture
def daily_host(daily_source):
    return daily_source


@pytest.fixture
def root_host(runtime):
    return runtime


def _scope_digest(ctx, **overrides):
    kwargs = dict(
        application=ctx.app,
        profile_lease=ctx.lease,
        execution_policy=ctx.app.spec.policy,
    )
    kwargs.update(overrides)
    return PaperRuntimeResources.phase_selection_resources_scope_digest(
        ctx.resources, **kwargs,
    )


def _source_args(ctx):
    return dict(
        resources=ctx.resources,
        runtime=ctx.app._runtime,
        application=ctx.app,
        profile_lease=ctx.lease,
        execution_policy=ctx.app.spec.policy,
    )


def _market_rows(rows):
    index = {row.key: row for row in rows}
    return (
        index["market.pit.source_rights"],
        index["market.daily_facts.source_rights"],
    )


def test_daily_source_scope_survives_counter_only_publication(
    daily_host, monkeypatch,
):
    ctx = daily_host
    owner = ctx.resources._runtime_qualification_owner
    lifecycle = owner._inference_qualification
    scope = _scope_digest(ctx)

    calls = []

    def forbidden(label):
        def call(*_args, **_kwargs):
            calls.append(label)
            raise AssertionError(label)
        return call

    monkeypatch.setattr(
        ObservedPaperMarketData, "probe", forbidden("source-probe"),
    )
    monkeypatch.setattr(
        "aq_next.paper_runtime_resources._verify_model_inference",
        forbidden("model-inference"),
    )
    issued = lifecycle._static_source_dependencies(
        **_source_args(ctx), issue_rights=True,
    )
    pit, facts = _market_rows(issued)
    assert pit.state == "VERIFIED", (pit, facts)
    assert facts.state == "VERIFIED", (pit, facts)
    pit_capability = lifecycle._source_bucket()["pit"]
    facts_capability = lifecycle._source_bucket()["daily"]

    original_generation = owner._generation
    try:
        # COUNTER_ONLY: no publish()/receipt adoption and no READY claim.
        owner._generation += 1
        assert _scope_digest(ctx) == scope

        checked = lifecycle.source_dependencies(**_source_args(ctx))
        checked_pit, checked_facts = _market_rows(checked)
        assert checked_pit.state == "VERIFIED", (checked_pit, checked_facts)
        assert checked_facts.state == "VERIFIED", (checked_pit, checked_facts)
        assert lifecycle._source_bucket()["pit"] is pit_capability
        assert lifecycle._source_bucket()["daily"] is facts_capability
        assert calls == []
        assert owner._published is None
        assert ctx.resources.model_ready is False
    finally:
        owner._generation = original_generation


def test_daily_source_scope_refuses_source_factory_and_owner_lifecycle_changes(
    daily_host,
):
    ctx = daily_host
    owner = ctx.resources._runtime_qualification_owner
    market = ctx.resources.snapshot_resolver.__self__
    baseline = _scope_digest(ctx)

    factory = market._provider_factories[0]
    original_revision = factory._public_revision["source_revision"]
    try:
        factory._public_revision["source_revision"] = (
            original_revision + "-controlled-change"
        )
        assert _scope_digest(ctx) != baseline

    finally:
        factory._public_revision["source_revision"] = original_revision

    lifecycle = owner._inference_qualification
    issued = lifecycle._static_source_dependencies(
        **_source_args(ctx), issue_rights=True,
    )
    pit, _facts = _market_rows(issued)
    assert pit.state == "VERIFIED", pit
    capability = lifecycle._source_bucket()["pit"]
    market.revoke_qualification_source_rights(capability)
    refused = lifecycle.source_dependencies(**_source_args(ctx))
    refused_pit, _facts = _market_rows(refused)
    assert refused_pit.state != "VERIFIED", refused_pit
    assert _scope_digest(ctx) != baseline

    with pytest.raises(PaperRuntimeResourceError):
        PaperRuntimeResources.model_qualification_probe_scope(
            ctx.resources,
            application=ctx.app,
            profile_lease=ctx.lease,
            execution_policy=ctx.app.spec.policy,
            daily_scope_task=object(),
        )

    owner.revoke()
    with pytest.raises(PaperRuntimeResourceError) as revoked:
        _scope_digest(ctx)
    assert revoked.value.code == "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID"
    owner.retire()
    assert owner._retired is True
    with pytest.raises(PaperRuntimeResourceError) as retired:
        _scope_digest(ctx)
    assert retired.value.code == "PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID"


def test_root_phase_selection_digest_remains_generation_bound(root_host):
    _profile, lease, bootstrap, _body, resources, policy, _probes = root_host
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    args = dict(
        application=app,
        profile_lease=lease,
        execution_policy=policy,
    )
    before = PaperRuntimeResources.phase_selection_resources_scope_digest(
        resources, **args,
    )
    original_generation = owner._generation
    try:
        owner._generation += 1
        after = PaperRuntimeResources.phase_selection_resources_scope_digest(
            resources, **args,
        )
        assert after != before
    finally:
        owner._generation = original_generation