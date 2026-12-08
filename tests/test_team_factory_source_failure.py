"""Original factory source rejection, without model or counter dispatch."""
from datetime import datetime, timezone, timedelta

import pytest

from aq_next.data.equity_disclosures import DisclosureCoverageError, EquityDisclosureProviderRegistry
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team_factory import PaperTeamRunnerFactory, PaperTeamFactoryError
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import TrustedCapacityRegistry
from test_team_factory_config_snapshot import _config4, _prepare, _make_factory


@pytest.fixture
def factory_case(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile, router_calls = _make_factory(tmp_path, monkeypatch)
    configuration = _config4()
    lease = isolated_profile_lease_factory(profile)
    registry = EquityDisclosureProviderRegistry((), profile_lease=lease)
    now = datetime(2026, 10, 4, 9, tzinfo=timezone(timedelta(hours=8)))
    factory = PaperTeamRunnerFactory(
        profile_dir=profile, configuration=configuration,
        record_store=TeamRecordStore(profile, profile_lease=lease),
        route_clients={}, capacity_registry=TrustedCapacityRegistry(),
        clock=lambda: ClockReading(now, now, "CONTROLLED_SOURCE_FAILURE"),
        clock_ready=lambda: True, disclosure_registry=registry,
    )
    return factory, configuration, registry, router_calls


def test_original_source_owner_cutoff_rejection_survives_factory_boundary(factory_case):
    factory, config, _, routers = factory_case
    with pytest.raises(PaperTeamFactoryError) as rejected:
        _prepare(factory, config, "original-source-cutoff-missing")
    assert rejected.value.code == "DISCLOSURE_CUTOFF_MISMATCH"
    assert str(rejected.value) == "DISCLOSURE_CUTOFF_MISMATCH"
    assert rejected.value.__suppress_context__ is True
    assert routers == [] and factory.record_store.list_runs() == ()


@pytest.mark.parametrize("code", ["DISCLOSURE_SOURCE_EVIDENCE_UNAVAILABLE", "NEWS_DISPATCH_EVIDENCE_CHANGED"])
def test_source_stable_code_does_not_expose_owner_text_or_location(factory_case, monkeypatch, code):
    factory, config, registry, routers = factory_case
    def unavailable(**_):
        raise DisclosureCoverageError(code, "PRIVATE_LOCATION", "PRIVATE_OWNER_DETAILS")
    monkeypatch.setattr(registry, "issue_dispatch_capability", unavailable)
    with pytest.raises(PaperTeamFactoryError) as rejected:
        _prepare(factory, config, "source-recheck-refused")
    assert rejected.value.code == code and rejected.value.args == (code,)
    assert "PRIVATE" not in str(rejected.value) and routers == []


@pytest.mark.parametrize("error", [
    DisclosureCoverageError("DISCLOSURE_/private/details", "PRIVATE_LOCATION", "PRIVATE_OWNER_DETAILS"),
    DisclosureCoverageError("UNRELATED_CAPABILITY_READY", "PRIVATE_LOCATION", "PRIVATE_OWNER_DETAILS"),
    RuntimeError("PRIVATE_UNKNOWN_DETAILS"),
])
def test_unknown_or_malformed_source_failure_keeps_original_generic_fallback(factory_case, monkeypatch, error):
    factory, config, registry, routers = factory_case
    def unavailable(**_):
        raise error
    monkeypatch.setattr(registry, "issue_dispatch_capability", unavailable)
    with pytest.raises(PaperTeamFactoryError) as rejected:
        _prepare(factory, config, "source-unknown-rejected")
    assert rejected.value.code == "TEAM_FACTORY_BINDING_INVALID"
    assert rejected.value.args == ("TEAM_FACTORY_BINDING_INVALID",) and routers == []
