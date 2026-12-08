"""Historical source-owner mechanism tests; all adapters are local fixtures.

These tests establish the fail-closed boundary and the in-process capability
protocol only. The SOURCE-labelled fixture is deliberately not a real source,
license, provider, history, model call, or Paper acceptance evidence.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import json
from threading import RLock
from types import MappingProxyType, SimpleNamespace

import pytest

import aq_next.data.paper_market_data as market_data_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.data.paper_market_data import (
    HistoricalSnapshotLineage,
    ObservedPaperMarketData,
    PaperMarketDataError,
    _HistoricalSourceReadMaterial,
    _PITSourceRightsOwnerContract,
    _PITSourceRightsOwnerFactory,
    _PITSourceRightsOwnerGrant,
)
from aq_next.data.snapshots import _snapshot_availability_rows
from aq_next.persistence.ledger import ClockReading
from aq_next.paper_replay_qualification import (
    HistoricalReplaySelection,
    PaperReplayQualificationError,
    _ReplayTimelineOwner,
)
from test_paper_application_config6_static_open import _make_account


_CONTRACT_ID = "AQN-PAPER-PIT-SOURCE-USE/1"
_TASK_ID = "historical-owner-test-task"
_ATTEMPT_ID = "historical-owner-test-attempt"
_TARGET_DATE = "2026-01-02"
_MARKET_AS_OF = datetime.fromisoformat("2026-01-02T15:00:00+08:00")
_KNOWLEDGE_CUTOFF = datetime.fromisoformat("2026-01-02T15:05:00+08:00")
_READING_START = ClockReading(
    datetime.fromisoformat("2026-10-07T10:00:00+08:00"),
    datetime.fromisoformat("2026-10-07T10:00:00.100000+08:00"),
    "CONTROLLED_TEST_CLOCK",
)
_READING_END = ClockReading(
    datetime.fromisoformat("2026-10-07T10:00:01+08:00"),
    datetime.fromisoformat("2026-10-07T10:00:01.100000+08:00"),
    "CONTROLLED_TEST_CLOCK",
)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _request_digest(request):
    body = dict(request)
    if type(body.get("symbols")) is tuple:
        body["symbols"] = list(body["symbols"])
    return hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()


def _snapshot_payload(symbol: str) -> dict:
    code, exchange_suffix = symbol.split(".")
    exchange = "SSE" if exchange_suffix == "SH" else "SZSE"
    instrument_id = f"CN.{exchange_suffix}.{code}"
    raw = {
        "instrument_id": instrument_id,
        "trade_date": _TARGET_DATE,
        "available_at": "2026-01-02T15:05:00+08:00",
        "open": "10.00", "high": "10.00", "low": "10.00", "close": "10.00",
        "volume": 1000,
    }
    adjusted = {**raw, "adjustment_version": "FIXTURE-QFQ-1"}
    return {
        "schema": "AQN-MARKET-SNAPSHOT/0.2",
        "snapshot_id": "HIST-FIXTURE-20260102",
        "revision_id": "HIST-FIXTURE-20260102-r1",
        "supersedes": None,
        "snapshot_at": _MARKET_AS_OF.isoformat(),
        "timezone": "Asia/Shanghai",
        "source": {"provider_id": "CALLER_CLAIM", "origin": "OBSERVED_FREE"},
        "instruments": [{
            "instrument_id": instrument_id,
            "symbol": symbol,
            "name": "Controlled Fixture Instrument",
            "exchange": exchange,
        }],
        "calendar": [{
            "exchange": exchange,
            "trade_date": _TARGET_DATE,
            "is_trading_day": True,
            "available_at": "2026-01-01T18:00:00+08:00",
        }],
        "prices": {"raw": [raw], "research_adjusted": [adjusted]},
        "financials": [{
            "instrument_id": instrument_id,
            "period_end": "2025-06-30",
            "published_at": "2025-08-30T18:00:00+08:00",
            "available_at": "2025-08-31T09:00:00+08:00",
            "fields": {"revenue": "100.00", "net_profit": "10.00"},
        }],
        "event_responses": [{
            "instrument_id": instrument_id,
            "status": "NO_EVENT",
            "available_at": "2026-01-02T15:05:00+08:00",
            "coverage_start": _TARGET_DATE,
            "coverage_end": _TARGET_DATE,
            "events": [],
        }],
    }


@pytest.fixture
def opened_market_owner(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "historical-source-owner",
    )
    bootstrap.open_paper_application(command_key="historical-source-owner-open")
    bootstrap.bind_execution_policy(command_key="historical-source-owner-policy")
    application = bootstrap.paper_application
    application._scheduler_stop.set()
    application._scheduler_wake.set()
    application._research_stop.set()
    application._research_wake.set()
    for worker in (application._scheduler_thread, application._research_thread):
        if worker is not None:
            worker.join(2)
            assert not worker.is_alive()
    resources = bootstrap._paper_resources
    # CONFIG/6 static open deliberately keeps the execution/fill resolver
    # unpublished. Historical source rights bind to the exact original lazy
    # snapshot owner captured by Resources, never to the App execution slot.
    owner = getattr(resources.snapshot_resolver, "__self__", None)
    assert type(owner) is ObservedPaperMarketData
    assert resources.snapshot_resolver.__func__ is ObservedPaperMarketData.snapshot
    assert owner.is_bound_to_runtime(application._runtime)
    scope = resources.model_qualification_probe_scope(
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    inputs = {
        "resources": resources,
        "application": application,
        "profile_lease": lease,
        "execution_policy": application.spec.policy,
        "configuration_digest": body["digest"],
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
        "purpose": "MODEL_QUALIFICATION",
    }
    try:
        yield owner, inputs, resources, application, lease
    finally:
        bootstrap.close()
        lease.close()


def _admit_fixture_owner(
    owner, inputs, monkeypatch, *, qualification: str,
    payload_mutator=None, price_revisions=None,
):
    state = {
        "grants": set(),
        "revoked_grants": set(),
        "revoked_lineages": set(),
        "reader_calls": [],
        "event_calls": [],
    }
    holder = {}
    symbol = inputs["symbols"][0]
    payload = _snapshot_payload(symbol)
    if payload_mutator is not None:
        payload_mutator(payload)
    payload_bytes = _canonical(payload).encode("utf-8")
    availability = _snapshot_availability_rows(payload)
    availability_revisions = tuple(
        (record_key, (price_revisions or {}).get(
            record_key, "fixture-revision-" + hashlib.sha256(record_key.encode()).hexdigest()[:12],
        ))
        for record_key in sorted(availability)
    )
    revision_bytes = b"controlled fixture source revision bytes"
    receipt_bytes = b"controlled fixture source acquisition receipt bytes"

    def issue_grant(actual_owner, request):
        grant = _PITSourceRightsOwnerGrant._issue(
            issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=_CONTRACT_ID,
            request_digest=_request_digest(request),
            source_generation=11,
            rights_generation=7,
            revocation_generation=1,
            qualification=qualification,
            evidence_digest=hashlib.sha256(b"fixture owner evidence").hexdigest(),
            _contract=holder["contract"],
            _owner=actual_owner,
            _issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        )
        state["grants"].add(id(grant))
        return grant

    def revalidate_grant(actual_owner, grant, request):
        if (
            actual_owner is not owner
            or grant._owner is not owner
            or grant._contract is not holder["contract"]
            or id(grant) not in state["grants"]
            or id(grant) in state["revoked_grants"]
            or grant.request_digest != _request_digest(request)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return grant

    def revoke_grant(actual_owner, grant):
        if actual_owner is not owner or id(grant) not in state["grants"]:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
        state["revoked_grants"].add(id(grant))

    def read_historical(actual_owner, grant, selection, **kwargs):
        assert actual_owner is owner
        assert kwargs["snapshot_store"] is kwargs["runtime"]._snapshot_store
        assert kwargs["source_rights"]._owner is owner
        assert grant.qualification == qualification
        state["reader_calls"].append((kwargs["task_id"], kwargs["attempt_id"]))
        return _HistoricalSourceReadMaterial._issue(
            issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            snapshot_payload=payload_bytes,
            source_revision_id="fixture-revision-20260102-1",
            source_revision_bytes=revision_bytes,
            acquisition_receipt_bytes=receipt_bytes,
            availability_revision_ids=availability_revisions,
        )

    def revalidate_historical(actual_owner, grant, capability, snapshot, selection, **kwargs):
        return (
            actual_owner is owner
            and grant._owner is owner
            and id(grant) in state["grants"]
            and id(grant) not in state["revoked_grants"]
            and grant.qualification == qualification
            and capability._owner is owner
            and capability._snapshot is snapshot
            and capability._selection is selection
            and capability._source_rights is kwargs["source_rights"]
            and snapshot.content_hash == capability.snapshot_content_digest
        )

    def revoke_historical(actual_owner, grant, capability, **_kwargs):
        if actual_owner is not owner or grant._owner is not owner:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_ISSUED")
        state["revoked_lineages"].add(id(capability))

    def revalidate_event(actual_owner, grant, capability, event_evidence, selection, **_kwargs):
        state["event_calls"].append(event_evidence)
        return (
            actual_owner is owner
            and id(grant) not in state["revoked_grants"]
            and id(capability) not in state["revoked_lineages"]
            and capability._selection is selection
            and event_evidence == {"event_id": "fixture-event", "record_digest": capability.record_digest}
        )

    def bind_owner(actual_owner, _request):
        if actual_owner is not owner:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
        contract = _PITSourceRightsOwnerContract._admit(
            issuer_token=market_data_module._PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
            provider_contract_id=_CONTRACT_ID,
            provider_id="CONTROLLED_LOCAL_FIXTURE",
            market_owner=actual_owner,
            qualification=qualification,
            issue_owner_grant=issue_grant,
            revalidate_owner_grant=revalidate_grant,
            revoke_owner_grant=revoke_grant,
            read_historical_snapshot=read_historical,
            revalidate_historical_snapshot=revalidate_historical,
            revoke_historical_snapshot=revoke_historical,
            revalidate_historical_event=revalidate_event,
        )
        holder["contract"] = contract
        return contract

    factory = _PITSourceRightsOwnerFactory._admit(
        issuer_token=market_data_module._PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        provider_contract_id=_CONTRACT_ID,
        provider_id="CONTROLLED_LOCAL_FIXTURE",
        adapter_type=ObservedPaperMarketData,
        qualification=qualification,
        bind_owner=bind_owner,
    )
    monkeypatch.setattr(
        market_data_module,
        "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG",
        MappingProxyType({_CONTRACT_ID: factory}),
    )
    rights = owner.issue_qualification_source_rights(**inputs)
    assert rights is not None
    return rights, state


def _selection(symbol: str) -> HistoricalReplaySelection:
    return HistoricalReplaySelection.build(
        target_date=_TARGET_DATE,
        market_as_of=_MARKET_AS_OF,
        knowledge_cutoff=_KNOWLEDGE_CUTOFF,
        symbols=(symbol,),
    )


def _resolve(owner, inputs, resources, application, lease, selection, *, task_id=_TASK_ID):
    stages = []
    readings = iter((_READING_START, _READING_END))

    def sampler(stage):
        stages.append(stage)
        return next(readings)

    result = owner.resolve_historical_snapshot(
        selection,
        task_id=task_id,
        attempt_id=_ATTEMPT_ID,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
        _wall_reading_sampler=sampler,
    )
    return result, stages


def test_empty_production_catalog_rejects_before_wall_sampler_or_reader(opened_market_owner):
    owner, _inputs, resources, application, lease = opened_market_owner
    assert market_data_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}
    stages = []
    readers = []
    owner._provider_factories = (lambda: readers.append("provider factory"),)
    selection = _selection("600519.SH")

    with pytest.raises(PaperMarketDataError) as rejected:
        owner.resolve_historical_snapshot(
            selection,
            task_id=_TASK_ID,
            attempt_id=_ATTEMPT_ID,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
            _wall_reading_sampler=lambda stage: stages.append(stage),
        )

    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    assert stages == []
    assert readers == []
    assert owner.provider is None
    assert market_data_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG == {}


def test_source_fixture_exercises_owner_store_receipt_and_revalidation_protocol(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease = opened_market_owner
    _rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="SOURCE",
    )
    selection = _selection(inputs["symbols"][0])

    (snapshot, lineage), stages = _resolve(
        owner, inputs, resources, application, lease, selection,
    )

    assert type(lineage) is HistoricalSnapshotLineage
    assert lineage.qualification == "SOURCE"  # fixture label; not source qualification evidence
    assert lineage.task_id == _TASK_ID and lineage.attempt_id == _ATTEMPT_ID
    assert lineage.actual_retrieval_readings == (_READING_START, _READING_END)
    assert stages == ["HISTORICAL_SOURCE_READ_BEGIN", "HISTORICAL_SOURCE_READ_END"]
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert snapshot.source.provider_id == "CONTROLLED_LOCAL_FIXTURE"
    assert snapshot.source.origin.value == "OBSERVED_FREE"
    assert snapshot.lineage_record.source_revision_digest == hashlib.sha256(
        b"controlled fixture source revision bytes"
    ).hexdigest()
    assert snapshot.lineage_record.source_acquisition_receipt_digest == hashlib.sha256(
        b"controlled fixture source acquisition receipt bytes"
    ).hexdigest()
    assert snapshot.lineage_record.retrieved_at_lower == _READING_START.lower
    assert snapshot.lineage_record.retrieved_at_upper == _READING_END.upper
    assert snapshot.stored_path.parent == resources.snapshot_store.import_dir
    assert owner.revalidate_historical_snapshot_lineage(
        lineage,
        snapshot,
        selection,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    ) is lineage

    event = {"event_id": "fixture-event", "record_digest": lineage.record_digest}
    assert owner.revalidate_historical_timeline_event(
        lineage,
        event,
        selection,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    ) is True
    assert state["event_calls"] == [event]


def test_controlled_lineage_is_never_accepted_as_source_by_replay_consumer(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease = opened_market_owner
    _rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="CONTROLLED",
    )
    selection = _selection(inputs["symbols"][0])
    (snapshot, lineage), _stages = _resolve(
        owner, inputs, resources, application, lease, selection,
    )
    assert lineage.qualification == "CONTROLLED"
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    replay_probe = SimpleNamespace(
        _lock=RLock(),
        _attempts={
            (_TASK_ID, _ATTEMPT_ID): SimpleNamespace(
                source_readings=list(lineage.actual_retrieval_readings),
            ),
        },
    )
    context = {"runtime": application._runtime, "market_owner": owner}

    with pytest.raises(PaperReplayQualificationError) as rejected:
        _ReplayTimelineOwner._verify_lineage(
            replay_probe, context, selection, snapshot, lineage,
            (_TASK_ID, _ATTEMPT_ID),
        )

    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_INVALID"
    assert state["revoked_lineages"] == set()


def test_historical_rights_and_lineage_cannot_cross_market_owners(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease = opened_market_owner
    _rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="SOURCE",
    )
    selection = _selection(inputs["symbols"][0])
    (snapshot, lineage), _stages = _resolve(
        owner, inputs, resources, application, lease, selection,
    )
    foreign_owner = ObservedPaperMarketData(owner.symbols, lambda: _READING_START)
    stages = []

    with pytest.raises(PaperMarketDataError) as foreign_read:
        foreign_owner.resolve_historical_snapshot(
            selection,
            task_id=_TASK_ID,
            attempt_id=_ATTEMPT_ID,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
            _wall_reading_sampler=lambda stage: stages.append(stage),
        )
    assert foreign_read.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    assert stages == []
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]

    with pytest.raises(PaperMarketDataError) as foreign_revalidate:
        foreign_owner.revalidate_historical_snapshot_lineage(
            lineage, snapshot, selection,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
        )
    assert foreign_revalidate.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED"
    with pytest.raises(PaperMarketDataError) as foreign_revoke:
        foreign_owner.revoke_historical_snapshot_lineage(lineage)
    assert foreign_revoke.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_ISSUED"

    assert owner.revalidate_historical_snapshot_lineage(
        lineage, snapshot, selection,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    ) is lineage


@pytest.mark.parametrize(
    "mutator",
    [
        pytest.param(
            lambda doc: [row.update(available_at="2026-01-02T15:06:00+08:00")
                         for series in doc["prices"].values() for row in series],
            id="availability-after-knowledge-cutoff",
        ),
        pytest.param(
            lambda doc: [row.update(trade_date="2026-01-03")
                         for series in doc["prices"].values() for row in series],
            id="price-date-after-target-date",
        ),
    ],
)
def test_future_historical_material_is_rejected_and_static_rights_revoked(
    opened_market_owner, monkeypatch, mutator,
):
    owner, inputs, resources, application, lease = opened_market_owner
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch,
        qualification="SOURCE",
        payload_mutator=mutator,
    )
    selection = _selection(inputs["symbols"][0])
    stages = []
    readings = iter((_READING_START, _READING_END))

    with pytest.raises(PaperMarketDataError) as rejected:
        owner.resolve_historical_snapshot(
            selection,
            task_id=_TASK_ID,
            attempt_id=_ATTEMPT_ID,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
            _wall_reading_sampler=lambda stage: (stages.append(stage), next(readings))[1],
        )

    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID"
    assert stages == ["HISTORICAL_SOURCE_READ_BEGIN", "HISTORICAL_SOURCE_READ_END"]
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    assert state["revoked_grants"] == {id(owner._qualification_source_rights_issued[id(rights)][4])}
    assert not resources.snapshot_store.import_dir.exists()


def test_revoking_original_static_rights_revokes_dependent_history_cap(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease = opened_market_owner
    rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch, qualification="SOURCE",
    )
    selection = _selection(inputs["symbols"][0])
    (snapshot, lineage), _stages = _resolve(
        owner, inputs, resources, application, lease, selection,
    )

    owner.revoke_qualification_source_rights(rights)

    assert id(lineage) in state["revoked_lineages"]
    with pytest.raises(PaperMarketDataError) as rejected:
        owner.revalidate_historical_snapshot_lineage(
            lineage,
            snapshot,
            selection,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
        )
    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED"


def test_reader_cannot_promote_caller_declared_lineage_record(
    opened_market_owner, monkeypatch,
):
    owner, inputs, resources, application, lease = opened_market_owner

    def caller_claim(doc):
        doc["historical_lineage"] = {"schema_id": "caller-asserted"}

    _rights, state = _admit_fixture_owner(
        owner, inputs, monkeypatch,
        qualification="SOURCE",
        payload_mutator=caller_claim,
    )
    selection = _selection(inputs["symbols"][0])
    stages = []
    readings = iter((_READING_START, _READING_END))

    with pytest.raises(PaperMarketDataError) as rejected:
        owner.resolve_historical_snapshot(
            selection,
            task_id=_TASK_ID,
            attempt_id=_ATTEMPT_ID,
            resources=resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
            _wall_reading_sampler=lambda stage: (stages.append(stage), next(readings))[1],
        )

    assert rejected.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID"
    assert stages == ["HISTORICAL_SOURCE_READ_BEGIN", "HISTORICAL_SOURCE_READ_END"]
    assert state["reader_calls"] == [(_TASK_ID, _ATTEMPT_ID)]
    # A failed read after BEGIN keeps its attempt side effect and revokes the
    # exact rights capability instead of silently retrying another source.
    assert owner._qualification_source_rights_revoked
    assert len(state["revoked_grants"]) == 1


def test_market_paper_replay_uses_distinct_issued_versions_at_two_cutoffs(opened_market_owner, tmp_path, monkeypatch):
    from aq_next.backtest_replay import ReplayBacktestClock
    from aq_next.backtest_runner import run_market_paper_replay_decision
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.backtest_history_providers import BacktestHistoryProvider
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.research.team_binding import MARKET_PAPER_ROLES, MARKET_PAPER_STRATEGY
    from test_backtest_runner import fake_transport, synthetic_calendar
    import test_paper_team_runtime_v2 as team
    import _lease_support

    owner, inputs, resources, application, lease = opened_market_owner
    symbol = inputs["symbols"][0]
    day = "2026-09-14"
    first = datetime.fromisoformat("2026-09-15T14:54:00+08:00")
    second = datetime.fromisoformat("2026-09-15T14:56:00+08:00")
    # A frozen monotonic source makes the two decisions explicitly scheduled.
    clock = ReplayBacktestClock(first, synthetic_calendar(), time_source=lambda: 1.0)
    profile = lease.profile_root / "backtest" / "bt-20260915T065400Z-00000001"
    with lease.operation(), lease.child_profile_operation(profile) as child:
        _lease_support.publish(child)
        context = team._build_runtime(
            tmp_path, team._UNUSED_MODEL_URL, strategy_version=MARKET_PAPER_STRATEGY,
            profile=profile, replay_clock=clock,
        )
        runtime = context["runtime"]
        scheduler = PaperScheduler.create(
            profile, profile_lease=context["lease"], manifest=team.scheduler_fixtures._manifest(),
            command_key="controlled-replay-market", runner=lambda _task: pytest.fail("unexpected scheduling"),
        )
        runtime.bind_emergency_control_owner(scheduler)
        monkeypatch.setattr(team.team_fixtures, "NOW", team._RUNNER_NOW)
        monkeypatch.setattr(team.team_fixtures, "DONE", team._ATTEMPT_DONE)
        monkeypatch.setattr(team.team_fixtures, "TASK_EXPIRES", team._TASK_EXPIRY)
        cache_path = lease.profile_root / "receipt-cache.sqlite3"
        cache = BacktestHistoryCache(cache_path, profile_lease=lease, provider_id="EFINANCE")
        cache.initialize_storage()
        for stamp, value in (("2026-09-14T18:00:00+08:00", 10.5), ("2026-09-15T14:55:00+08:00", 10.75)):
            transport = fake_transport(close=value, symbol=symbol)
            provider = BacktestHistoryProvider(
                cache, source="EFINANCE", transport=transport,
                clock=lambda: datetime.fromisoformat(stamp),
            )
            for adjust in ("raw", "qfq"):
                provider.fetch_daily(symbol, day, day, adjust, refresh=True)
        cache.close()
        reader_cache = BacktestHistoryCache(
            cache_path, profile_lease=lease, provider_id="EFINANCE", read_only=True,
        )
        reader = BacktestHistoryProvider(reader_cache, source="EFINANCE")
        source_before = application._runtime._ledger.snapshot()
        prices = []
        decisions = []

        try:
            for index, cutoff in enumerate((first, second), start=1):
                clock.advance_to(cutoff)
                selected = {
                    adjust: reader.replay_view_as_known_at(
                        symbol, cutoff.isoformat(), window=(day, day), adjust=adjust,
                    )
                    for adjust in ("raw", "qfq")
                }
                views = {adjust: view["rows"][0] for adjust, view in selected.items()}
                prices.append(views["raw"]["close"])
                instrument_id = _snapshot_payload(symbol)["instruments"][0]["instrument_id"]

                def prepare(doc):
                    doc["snapshot_id"] = doc["revision_id"] = f"CONTROLLED-REPLAY-{index}"
                    doc["snapshot_at"] = cutoff.isoformat()
                    for row in (*doc["calendar"], *doc["prices"]["raw"], *doc["prices"]["research_adjusted"]):
                        row.update(trade_date=day, available_at="2026-09-14T16:30:00+08:00")
                    for basis, adjust in (("raw", "raw"), ("research_adjusted", "qfq")):
                        row = views[adjust]
                        doc["prices"][basis][0].update(
                            {k: str(row[k]) for k in ("open", "high", "low", "close")},
                            volume=int(row["volume"]),
                        )
                    doc["event_responses"] = [{
                        **doc["event_responses"][0], "coverage_start": day, "coverage_end": day,
                        "available_at": "2026-09-14T16:30:00+08:00",
                    }]

                revisions = {
                    f"price|{basis}|{instrument_id}|{day}": selected[adjust]["source_lineage"]["rows"][0]["version_id"]
                    for basis, adjust in (("RAW", "raw"), ("RESEARCH_ADJUSTED", "qfq"))
                }
                with monkeypatch.context() as issuer_patch:
                    _admit_fixture_owner(
                        owner, inputs, issuer_patch, qualification="SOURCE",
                        payload_mutator=prepare, price_revisions=revisions,
                    )
                    selection = HistoricalReplaySelection.build(
                        target_date=cutoff.date().isoformat(), market_as_of=cutoff,
                        knowledge_cutoff=cutoff, symbols=(symbol,),
                    )
                    (snapshot, lineage), _ = _resolve(
                        owner, inputs, resources, application, lease, selection,
                        task_id=f"controlled-market-replay-{index}",
                    )
                    decision = run_market_paper_replay_decision(
                        runtime, clock, reader, snapshot, lineage, selection,
                        source_application=application, expires_at=datetime.fromisoformat(team._TASK_EXPIRY),
                    )
                decisions.append(decision)
                assert decision.task.created_at == cutoff.isoformat()
                assert decision.task.strategy_version == MARKET_PAPER_STRATEGY
                assert set(row["request"]["role_id"] for row in context["store"].list_requests(decision.team_run_id)) == set(MARKET_PAPER_ROLES)
                assert runtime._issued_snapshots
                imported = next(row[0] for row in runtime._issued_snapshots.values() if row[0].content_hash == snapshot.content_hash)
                assert imported.stored_path.is_relative_to(profile)
                assert float(imported.raw_prices[0].close) == prices[-1]
                assert imported.lineage_record.retrieved_at_upper == _READING_END.upper
            assert prices == [10.5, 10.75]
            assert decisions[0].provenance.snapshot_content_hash != decisions[1].provenance.snapshot_content_hash
            assert context["factory"].prepare_calls == 2
            assert not context["ledger"].snapshot()["orders"]
            assert application._runtime._ledger.snapshot() == source_before
        finally:
            reader_cache.close()
            scheduler.close()
    _lease_support.clear()


def test_workbench_market_paper_replays_two_qualified_days(opened_market_owner, tmp_path, monkeypatch):
    from contextlib import closing
    from decimal import Decimal
    import sqlite3
    import time

    from aq_next.backtest_runner import STRATEGY_CONFIG_SCHEMA
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.backtest_history_providers import BacktestHistoryProvider
    from aq_next.data.minute_replay_imports import MinuteReplayImportStore
    from aq_next.paper_presets import _saved_strategy_identity
    from aq_next.research.team_binding import MARKET_PAPER_STRATEGY
    from aq_next.research.team_factory import PaperTeamRunnerFactory
    from aq_next.workbench import Workbench
    from test_backtest_runner import fake_transport, synthetic_calendar
    from test_configured_minute_backtest_flow import _minute_dataset
    import test_paper_team_runtime_v2 as models

    owner, rights_args, _, source, lease = opened_market_owner
    root = lease.profile_root
    from test_paper_account_config_v4 import _controlled_model_binding

    import _lease_support

    _lease_support.publish(lease)
    route, _ = _controlled_model_binding(root, profile_lease=lease)
    route["capacity"]["capacity_basis"]["observed_at"] = "2026-08-01T00:00:00+08:00"
    from aq_next.research.team_binding import MODEL_ROLE_IDS

    monkeypatch.setattr(
        "aq_next.paper_bootstrap._build_current_config4_team_role_routes",
        lambda *_args, **_kwargs: [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ],
    )
    symbol = rights_args["symbols"][0]
    cache = BacktestHistoryCache(
        root / "data" / "backtest" / "source-cache" / "EFINANCE" / "history-cache.sqlite3",
        profile_lease=lease, provider_id="EFINANCE",
    )
    cache.initialize_storage()
    for begin, end, received, close in (
        ("2026-08-10", "2026-09-23", "2026-09-23T18:00:00+08:00", 10.50),
        ("2026-09-24", "2026-09-24", "2026-09-24T18:00:00+08:00", 10.75),
        ("2026-09-25", "2026-09-25", "2026-09-25T18:00:00+08:00", 10.90),
    ):
        for adjust in ("raw", "qfq"):
            price = close if adjust == "raw" else round(close - 0.25, 2)
            provider = BacktestHistoryProvider(
                cache, source="EFINANCE", transport=fake_transport(close=price, symbol=symbol),
                clock=lambda: datetime.fromisoformat(received),
            )
            provider.fetch_daily(symbol, begin, end, adjust)
    cache.close()
    reader = BacktestHistoryProvider(
        BacktestHistoryCache(cache.path, profile_lease=lease, provider_id="EFINANCE", read_only=True),
        source="EFINANCE",
    )
    original_resolve = ObservedPaperMarketData.resolve_historical_snapshot
    seen = []

    def resolve(actual, selection, **args):
        assert actual is owner
        cutoff = selection.knowledge_cutoff
        day = {"2026-09-24": "2026-09-23", "2026-09-25": "2026-09-24"}[cutoff.date().isoformat()]
        instrument = _snapshot_payload(symbol)["instruments"][0]["instrument_id"]
        views = {}
        revisions = {}
        for adjust, basis in (("raw", "RAW"), ("qfq", "RESEARCH_ADJUSTED")):
            view = reader.replay_view_as_known_at(symbol, cutoff.isoformat(), window=(day, day), adjust=adjust)
            views[adjust] = view["rows"][0]
            revisions[f"price|{basis}|{instrument}|{day}"] = view["source_lineage"]["rows"][0]["version_id"]
        seen.append((cutoff.date().isoformat(), views["raw"]["close"]))

        def payload(doc):
            doc["snapshot_id"] = doc["revision_id"] = "CONTROLLED-ENTRY-" + day
            doc["snapshot_at"] = cutoff.isoformat()
            available = day + "T18:00:00+08:00"
            for item in (*doc["calendar"], *doc["prices"]["raw"], *doc["prices"]["research_adjusted"]):
                item.update(trade_date=day, available_at=available)
            for basis, adjust in (("raw", "raw"), ("research_adjusted", "qfq")):
                row = views[adjust]
                doc["prices"][basis][0].update(
                    {k: str(row[k]) for k in ("open", "high", "low", "close")},
                    volume=int(row["volume"]),
                )
            doc["event_responses"][0].update(coverage_start=day, coverage_end=day, available_at=available)

        _admit_fixture_owner(actual, rights_args, monkeypatch, qualification="SOURCE",
                             payload_mutator=payload, price_revisions=revisions)
        return original_resolve(actual, selection, **args)

    monkeypatch.setattr(ObservedPaperMarketData, "resolve_historical_snapshot", resolve)

    original_prepare = PaperTeamRunnerFactory.prepare

    def model_prepare(factory, task, evidence, evidence_refs, **bindings):
        context = original_prepare(factory, task, evidence, evidence_refs, **bindings)
        when = datetime.fromisoformat(task.created_at)
        instant = when.isoformat()
        reading = ClockReading(when, when, "REPLAY_BACKTEST_CLOCK")
        spec = json.loads(factory._configuration_json)
        monkeypatch.setattr(models, "_CONFIG_DIGEST", spec["digest"])
        monkeypatch.setattr(models.team_fixtures, "NOW", instant)
        monkeypatch.setattr(models.team_fixtures, "DONE", instant)
        monkeypatch.setattr(models.team_fixtures, "TASK_EXPIRES", task.expires_at)
        # The shared test fixture adapts fake calls to the durable START/3 writer.
        models._TeamFactory(
            factory.record_store, binding_reading=reading, completion_readings=(reading,) * 5,
        ).prepare(task, evidence, evidence_refs, **bindings)
        fake = models.team_fixtures.SourceRoleRouter(
            factory.record_store, run_id=context.binding["run_id"],
        )
        router = context.runner._role_router
        router.preflight = fake.preflight
        def complete_role(role_id, request_id, messages, response_format, *, validate_output):
            completion = fake.complete_role(role_id, request_id, messages, response_format)
            assert validate_output(completion.receipt.content)
            return completion

        router.complete_role = complete_role
        return context

    monkeypatch.setattr(PaperTeamRunnerFactory, "prepare", model_prepare)
    payload = _minute_dataset(tmp_path)
    for item in payload["entries"]:
        item["symbol"] = symbol.split(".")[0]
        item["exchange"] = "SSE" if symbol.endswith(".SH") else "SZSE"
        # The formal team may accept after 09:34. Supply full, later bars so
        # the replay matcher has a post-acceptance participation opportunity.
        day = item["trade_date"]
        item["csv_text"] += "".join(
            f"{day}T09:{minute:02d}:00+08:00,10.50,10.60,10.40,10.50,1000,10500.00\n"
            for minute in range(35, 46)
        )
    dataset = MinuteReplayImportStore(root, profile_lease=lease).import_dataset(payload)
    workbench = Workbench(root, application=source, profile_lease=lease)
    runner = workbench._backtest_runner()
    runner.calendar_factory = synthetic_calendar
    ledger_before = source._runtime._ledger.snapshot()
    identity = _saved_strategy_identity(None, MARKET_PAPER_STRATEGY)
    strategy = {
        "schema": STRATEGY_CONFIG_SCHEMA, "source": "PaperPresetService.typed_configuration",
        "preset_id": "controlled-market-entry", "preset_version": 1,
        "preset_digest": "sha256:" + "1" * 64, "configuration_digest": "2" * 64,
        "parent_preset_digest": None, "changes": {}, "field_diff": {}, "parameters": {},
        "strategy_version": MARKET_PAPER_STRATEGY, "strategy_version_digest": identity["strategy_digest"],
    }
    submitted = workbench.execute("backtest_run", {
        "symbols": [symbol], "start_date": "2026-09-24", "end_date": "2026-09-25",
        "initial_cash": "10000.00", "minute_dataset_id": dataset["dataset_id"],
        "strategy_config": strategy, "clock_speed": 120,
    })
    backtest_id = submitted.get("backtest_id") or submitted["submission_id"]
    until = time.monotonic() + 180
    while time.monotonic() < until:
        status = runner.status(backtest_id)
        if status["status"] != "RUNNING":
            break
        time.sleep(0.05)
    assert status["status"] == "COMPLETED", status.get("failure_code")
    report = workbench.execute("backtest_report", {"backtest_id": backtest_id})
    assert seen == [("2026-09-24", 10.50), ("2026-09-25", 10.75)]
    assert status["orders_filled"] == 1
    assert report["coverage"]["research_execution"]["completed_team_rounds"] == 2
    order, = report["orders"]
    fill, = report["fills"]
    assert order["state"] == "FILLED"
    assert fill["order_id"] == order["order_id"]
    assert fill["fill_quantity"] == order["quantity"] == 100
    assert fill["source_provider"] == "BACKTEST-HISTORY-REPLAY"
    assert Decimal(fill["gross"]) == Decimal(fill["price"]) * 100 == Decimal("1050.00")
    ledger_path = runner.profile_path(backtest_id) / "paper.sqlite3"
    with closing(sqlite3.connect(ledger_path.as_uri() + "?mode=ro", uri=True)) as db:
        child_state = json.loads(db.execute("SELECT body FROM state WHERE id = 1").fetchone()[0])
    assert child_state["orders"][order["order_id"]]["fill_progress"]["filled_quantity"] == 100
    assert sum(
        lot["quantity"] for lot in child_state["lots"] if lot["instrument_id"] == order["instrument_id"]
    ) == 100
    assert Decimal(child_state["cash"]) == Decimal("10000.00") - Decimal(fill["gross"]) - Decimal(fill["fees"])
    cold = Workbench(root, application=source, profile_lease=lease)
    reopened = cold.execute("backtest_report", {"backtest_id": backtest_id})
    assert reopened["orders"] == report["orders"]
    assert reopened["fills"] == report["fills"]
    assert reopened["final_cash"] == child_state["cash"] == "8944.98"
    assert reopened["final_position_market_value"] == "1075.00"
    assert reopened["final_equity"] == "10019.98"
    assert report["return_pct"] == reopened["return_pct"] == "0.20"
    assert reopened["decisions"] == report["decisions"]
    decisions = report["decisions"]
    assert [row["knowledge_cutoff"] for row in decisions] == [
        "2026-09-24T09:31:00+08:00", "2026-09-25T09:31:00+08:00",
    ]
    assert decisions[0]["snapshot_id"] != decisions[1]["snapshot_id"]
    assert decisions[0]["status"] == "ACCEPTED"
    assert decisions[0]["order_id"] == order["order_id"]
    assert reopened["daily_equity"][0]["position_market_value"] == "1050.00"
    assert reopened["final_valuation"] == {
        "status": "AVAILABLE", "reason_code": None,
        "knowledge_cutoff": "2026-09-25T09:31:00+08:00", "missing_instruments": [],
    }
    unpriced = runner._equity_row(child_state, {"market_paper_valuation": {}}, "2026-09-25")
    assert unpriced["cash"] == "8944.98"
    assert unpriced["position_market_value"] is None and unpriced["equity"] is None
    assert unpriced["valuation"] == {
        "status": "UNAVAILABLE", "reason_code": "PIT_RAW_MARK_MISSING",
        "knowledge_cutoff": None, "missing_instruments": [order["instrument_id"]],
    }
    assert source._runtime._ledger.snapshot() == ledger_before
