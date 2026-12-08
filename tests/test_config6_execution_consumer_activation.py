"""CONTROLLED owner lifecycle checks for original CONFIG6 execution wiring.

Private collector/capability sentinels isolate the post-publication consumer
seam. They create no source rights, production qualification, TEST capability,
model request, or financial command. The normal EMPTY catalogs stay closed.
"""

import json

import pytest

import aq_next.paper_runtime_qualification as qualification
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
from aq_next.paper_application import PaperApplicationError
from aq_next.persistence.ledger import LedgerError
from test_paper_runtime_qualification import runtime as opened_config6


@pytest.fixture
def controlled_publication(opened_config6, monkeypatch):
    profile, lease, bootstrap, body, resources, policy, probes = opened_config6
    app = bootstrap.paper_application
    owner = resources._runtime_qualification_owner
    rows = (qualification._verified(
        "controlled.consumer_activation", {"scope": "SOURCE_WIRING_ONLY"},
    ),)
    monkeypatch.setattr(owner, "_collect", lambda **_kwargs: rows)
    owner._generation = 1
    capability = qualification.PaperRuntimeQualifiedCapability(
        owner=owner, lease=lease, generation=owner._generation,
        binding_digest=owner._binding_digest(json.loads(owner._configuration_json)),
        evidence_digest=qualification.digest([row.as_dict() for row in rows]),
        _token=qualification._CAPABILITY_TOKEN,
    )
    owner._published = capability
    # This private CONTROLLED boundary bypasses inference/publication only;
    # the original capability revalidator and consumer owner checks stay real.
    monkeypatch.setattr(owner, "publish", lambda **_kwargs: capability)
    yield profile, lease, bootstrap, body, resources, policy, probes, capability


def _consumers(app):
    runner = app._scheduler._runner
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    return runner, coordinator


def test_owner_publication_connects_original_quote_and_fill_consumers(controlled_publication):
    _, _, bootstrap, _, resources, _, _, capability = controlled_publication
    app = bootstrap.paper_application
    market = resources.snapshot_resolver.__self__
    runner, coordinator = _consumers(app)
    before = app._runtime.read_ledger()
    assert resources.price_resolver is resources.event_resolver is None
    assert coordinator._price_resolver is app._event_resolver is runner._event_resolver is None
    report = app.qualify_runtime()
    assert report["state"] == "QUALIFIED"
    assert app._runtime_qualified_capability is capability
    assert coordinator._price_resolver.__self__ is market
    assert coordinator._price_resolver.__func__ is ObservedPaperMarketData.price_for
    assert app._event_resolver is runner._event_resolver is market
    assert app.spec.paper_fill_ready is app.spec.real_data_ready is True
    # Static resource identities do not change to publish the consumer seam.
    assert resources.price_resolver is resources.event_resolver is None
    assert app._runtime.read_ledger() == before
    app._bind_runtime_qualification_owner(resources)


@pytest.mark.parametrize("changed", ["snapshot", "registry", "clock", "coordinator"])
def test_foreign_owner_or_consumer_blocks_activation_before_any_wiring(
    controlled_publication, changed,
):
    _, _, bootstrap, _, resources, _, _, _ = controlled_publication
    app = bootstrap.paper_application
    market = resources.snapshot_resolver.__self__
    runner, coordinator = _consumers(app)
    before = app._runtime.read_ledger()
    if changed == "snapshot":
        resources.snapshot_resolver = lambda _task: None
    elif changed == "registry":
        market._phase_evidence_registry = PhaseEvidenceProviderRegistry(())
    elif changed == "clock":
        market._clock = lambda: None
    else:
        coordinator._price_resolver = lambda *_args: "1.00"
    with pytest.raises(PaperApplicationError) as rejected:
        app.qualify_runtime()
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_EXECUTION_BINDING_INVALID"
    assert app._runtime_qualified_capability is None
    assert app._event_resolver is runner._event_resolver is None
    assert app.spec.paper_fill_ready is app.spec.model_ready is False
    assert app._runtime.read_ledger() == before


def test_revocation_invalidates_new_work_but_keeps_owned_accepted_order_source(
    controlled_publication,
):
    _, _, bootstrap, _, resources, _, _, _ = controlled_publication
    app = bootstrap.paper_application
    app.qualify_runtime()
    market = resources.snapshot_resolver.__self__
    runner, coordinator = _consumers(app)
    quote = coordinator._price_resolver
    before = app._runtime.read_ledger()
    app.revoke_runtime_qualification()
    assert app._runtime_qualified_capability is None
    assert app.spec.model_ready is app.spec.real_data_ready is app.spec.paper_fill_ready is False
    assert app._event_resolver is runner._event_resolver is market
    assert coordinator._price_resolver is quote
    assert app._config6_accepted_execution_binding(market) is True
    with pytest.raises(LedgerError) as rejected:
        app._assert_runtime_qualified()
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_REQUIRED"
    assert app._runtime.read_ledger() == before
    market._phase_evidence_registry = PhaseEvidenceProviderRegistry(())
    assert app._config6_accepted_execution_binding(market) is False


def test_changed_consumer_is_rejected_by_new_commitment_final_fence(
    controlled_publication,
):
    _, _, bootstrap, _, _, _, _, _ = controlled_publication
    app = bootstrap.paper_application
    app.qualify_runtime()
    _, coordinator = _consumers(app)
    coordinator._price_resolver = lambda *_args: "1.00"
    with pytest.raises(LedgerError) as rejected:
        app._assert_runtime_qualified()
    assert rejected.value.code == "PAPER_RUNTIME_QUALIFICATION_EXECUTION_BINDING_INVALID"
    assert app._runtime_qualified_capability is None
    assert app.spec.model_ready is app.spec.paper_fill_ready is False


def test_failed_status_inspection_invalidates_published_readiness(
    controlled_publication, monkeypatch,
):
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError

    _, _, bootstrap, _, resources, _, _, _ = controlled_publication
    app = bootstrap.paper_application
    app.qualify_runtime()
    before = app._runtime.read_ledger()

    def unavailable(**_kwargs):
        raise PaperRuntimeResourceError("PAPER_RUNTIME_QUALIFICATION_UNAVAILABLE")

    monkeypatch.setattr(resources, "inspect_runtime_qualification", unavailable)
    report = app._runtime_qualification_status()
    assert report["state"] == "NOT_READY"
    assert app.spec.model_ready is app.spec.real_data_ready is app.spec.paper_fill_ready is False
    assert app._runtime_qualified_capability is None
    assert app._runtime.read_ledger() == before


def test_empty_production_catalog_never_attaches_execution_consumers(opened_config6):
    _, _, bootstrap, _, resources, _, _ = opened_config6
    app = bootstrap.paper_application
    runner, coordinator = _consumers(app)
    before = app._runtime.read_ledger()
    result = app.qualify_runtime(start_key="execution-binding-empty-production")
    assert result["state"] == "NOT_READY"
    assert "PHASE_PROVIDER_NOT_READY" in result["reason_codes"]
    assert app._event_resolver is runner._event_resolver is coordinator._price_resolver is None
    assert app._runtime_qualified_capability is None
    assert app._runtime.read_ledger() == before
