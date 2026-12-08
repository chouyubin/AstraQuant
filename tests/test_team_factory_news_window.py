"""The Paper NEWS window belongs to the registered source query, not RAW bars."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

import test_equity_disclosure_coverage as disclosures
from aq_next.data.equity_disclosures import (
    REMOTE_MODEL_INPUT,
    REQUIRED_LOCAL_USES,
    EquityDisclosureProviderRegistry,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.research.team_factory import PaperTeamFactoryError, PaperTeamRunnerFactory
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_router import TrustedCapacityRegistry
from test_runtime_qualified_news_v1 import _one_security_snapshot_bytes
from test_team_factory_config_snapshot import _config4


_CUTOFF = datetime.fromisoformat("2026-10-04T00:30:02+08:00")
_CUTOFF_UTC = _CUTOFF.astimezone(timezone.utc)
_USES = tuple(sorted((*REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT)))


@pytest.fixture
def news_window_case(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "paper-news-window"
    profile.mkdir()
    lease = isolated_profile_lease_factory(profile)
    store = TeamRecordStore(profile, profile_lease=lease)
    snapshot = SnapshotStore(profile / "imports", profile_lease=lease).import_json(
        _one_security_snapshot_bytes(), knowledge_cutoff=_CUTOFF, synthetic=True,
    )
    assert snapshot.raw_prices
    clock = disclosures._trusted_clock(
        lower=(_CUTOFF - timedelta(seconds=1)).isoformat(),
        upper=_CUTOFF.isoformat(),
    )

    def setup(*, records, end_at=_CUTOFF_UTC, start_at="2026-10-01T00:00:00+08:00",
              second_request=None, rights_uses=_USES):
        request = replace(
            disclosures._request(_CUTOFF.isoformat()),
            start_at=start_at,
            end_at=end_at.isoformat(),
        )
        registry, adapter, _, _ = disclosures._make_registry(
            request=request, records=records, source_as_of=_CUTOFF.isoformat(),
            rights_uses=rights_uses,
        )
        resolve_calls = []

        def resolve_request(instrument_id, cutoff):
            resolve_calls.append((instrument_id, cutoff))
            return request if len(resolve_calls) == 1 else second_request

        registered = replace(
            registry._contracts[disclosures.CONTRACT_ID], resolve_request=resolve_request,
        )
        factory = PaperTeamRunnerFactory(
            profile_dir=profile, configuration=_config4(), record_store=store,
            route_clients={}, capacity_registry=TrustedCapacityRegistry(),
            clock=clock, clock_ready=lambda: True,
            disclosure_registry=EquityDisclosureProviderRegistry((registered,)),
        )
        return factory, snapshot, request, adapter, resolve_calls

    return setup


@pytest.mark.parametrize("strict", [False, True], ids=["resolution", "strict-coverage"])
@pytest.mark.parametrize("status", ["PRESENT", "NO_EVENT"])
def test_qualified_source_window_is_independent_of_price_history(news_window_case, strict, status):
    rows = [disclosures._record()] if status == "PRESENT" else []
    factory, snapshot, request, adapter, resolve_calls = news_window_case(records=rows)
    instrument_ids = (request.instrument_id,)
    assert snapshot.raw_prices[0].trade_date < datetime.fromisoformat(request.start_at).date()
    assert _CUTOFF.date() != _CUTOFF_UTC.date()

    if strict:
        coverage = factory.resolve_disclosure_coverage(
            snapshot, instrument_ids, required_uses=_USES,
        )[request.instrument_id]
    else:
        resolution = factory.resolve_disclosure_resolutions(
            snapshot, instrument_ids, required_uses=_USES,
        )[request.instrument_id]
        assert resolution.status == status and resolution.error_code is None
        coverage = resolution.coverage

    assert resolve_calls == [(request.instrument_id, snapshot.knowledge_cutoff.isoformat())]
    assert adapter.calls == 1 and coverage is not None and coverage.status == status
    payload = coverage.as_dict()
    assert payload["query"]["start_at"] == request.start_at
    assert payload["query"]["end_at"] == request.end_at
    assert tuple(payload["rights"]["permitted_uses"]) == _USES
    assert len(payload["records"]) == len(rows)


def test_closed_query_ending_before_cutoff_cannot_be_replaced_by_second_resolution(news_window_case):
    different_request = disclosures._request(_CUTOFF.isoformat())
    factory, snapshot, request, adapter, resolve_calls = news_window_case(
        records=[], end_at=_CUTOFF_UTC - timedelta(seconds=1), second_request=different_request,
    )

    resolution = factory.resolve_disclosure_resolutions(
        snapshot, (request.instrument_id,), required_uses=_USES,
    )[request.instrument_id]

    assert resolution.status == "COVERAGE_GAP" and resolution.coverage is None
    assert resolution.error_code == "DISCLOSURE_RESEARCH_RANGE_UNPROVEN"
    assert resolution.provider_contract_id == disclosures.CONTRACT_ID
    assert resolve_calls == [(request.instrument_id, snapshot.knowledge_cutoff.isoformat())]
    assert adapter.calls == 1


def test_strict_window_rejects_before_acquisition(news_window_case):
    factory, snapshot, request, adapter, resolve_calls = news_window_case(
        records=[], end_at=_CUTOFF_UTC - timedelta(seconds=1),
        start_at="2026-09-01T00:00:00+08:00",
    )

    with pytest.raises(PaperTeamFactoryError) as caught:
        factory.resolve_disclosure_coverage(snapshot, (request.instrument_id,), required_uses=_USES)

    assert caught.value.code == "DISCLOSURE_RESEARCH_RANGE_UNPROVEN"
    assert resolve_calls == [(request.instrument_id, snapshot.knowledge_cutoff.isoformat())]
    assert adapter.calls == 0


def test_resolving_a_window_does_not_grant_remote_news_rights(news_window_case):
    factory, snapshot, request, adapter, resolve_calls = news_window_case(
        records=[], rights_uses=REQUIRED_LOCAL_USES,
    )

    resolution = factory.resolve_disclosure_resolutions(
        snapshot, (request.instrument_id,), required_uses=_USES,
    )[request.instrument_id]

    assert resolution.status == "RIGHTS_UNAVAILABLE" and resolution.coverage is None
    assert resolution.error_code == "RIGHTS_NOT_GRANTED"
    assert resolve_calls == [(request.instrument_id, snapshot.knowledge_cutoff.isoformat())]
    assert adapter.calls == 1
