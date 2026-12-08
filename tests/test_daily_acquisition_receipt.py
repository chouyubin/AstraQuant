"""CONTROLLED runtime-source provenance, distinct from static rights and hashes."""
from contextlib import contextmanager
from types import SimpleNamespace
from decimal import Decimal

import pytest

import aq_next.paper_runtime_resources as resource_module
import aq_next.data.paper_daily_source_consumer as daily_source_consumer
from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_acquisition_host import _admit
from test_daily_source_consumer_binding import DAILY_FACTS_PURPOSE, daily_source_host
from test_paper_daily_acquisition import MODEL_SOURCE_USE, acquisition_case


def test_plain_cold_import_does_not_become_source_qualified_by_static_rights(daily_source_host):
    _admit(daily_source_host)
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    before = app._runtime._ledger.snapshot()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SNAPSHOT_NOT_READY"):
        market.daily_risk_observation_marks(("CN.SH.600000",), "2026-09-21")
    assert market._daily_acquisition_receipts == {}
    assert app._runtime._ledger.snapshot() == before


def test_lower_level_capture_does_not_issue_runtime_provenance(acquisition_case):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    snapshot = case.acquire()
    assert case.market._daily_acquisition_receipts == {}
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=("CN.SH.600000",))


def _controlled_host_clock(case, monkeypatch):
    # Only the clock transport/type seam is controlled. The original host
    # checks, per-wire guard, Snapshot import and DATA settlement still run.
    from datetime import datetime
    import aq_next.data.free_market_data as daily_transport

    class ControlledCaptureClock(datetime):
        @classmethod
        def now(cls, tz=None):
            captured = datetime.fromisoformat(case.clock.value)
            return captured.astimezone(tz) if tz is not None else captured

    # This controls the fake HTTP transport's clock only, not a stored receipt
    # or any real clock. Source capture and scenario clock describe one event.
    monkeypatch.setattr(daily_transport, "datetime", ControlledCaptureClock)
    cls = type(case.clock)
    monkeypatch.setattr(resource_module, "WindowsNtpClock", cls)
    monkeypatch.setattr(cls, "_source", object(), raising=False)
    monkeypatch.setattr(cls, "calibration_generation", property(lambda self: 1), raising=False)
    monkeypatch.setattr(cls, "status", lambda self: {"trusted": True, "provider": self.provider_id}, raising=False)


def test_original_host_records_opaque_receipt_after_guarded_data_settlement(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    snapshot = acquire_daily_snapshot_from_runtime(case.market, SimpleNamespace(task_key="controlled-host-receipt"))
    receipt = validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=("CN.SH.600000",))
    assert receipt.content_hash == snapshot.content_hash
    assert len(receipt.data_usage_ids) == 2 and len(case.daily_calls) == 2
    assert case.resources.data_usage_status_reader()["succeeded_calls"] == 2
    marks = case.market.daily_risk_observation_marks(("CN.SH.600000",), "2026-09-21")
    assert marks["content_hash"] == snapshot.content_hash
    assert Decimal(marks["marks"][0]["price"]) == Decimal("10.00")
    assert marks["marks"][0]["price_basis"] == "RAW"
    assert not case.app.spec.paper_fill_ready
    # Removing a process-local receipt models only a missing runtime proof,
    # not a real restart-acceptance claim. Original stored bytes remain.
    case.market._daily_acquisition_receipts.clear()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=("CN.SH.600000",))
    assert case.app._runtime._snapshot_store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    ).content_hash == snapshot.content_hash


def test_superseded_collection_cannot_publish_standard_receipt(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    gate = case.app._intervention_gate
    epoch = gate.observation_epoch()
    before = case.app._runtime._ledger.snapshot()

    @contextmanager
    def publish():
        with gate.intervention("controlled-operator", "resume", {}):
            with gate.observation_commit_context(epoch):
                yield

    with pytest.raises(ValueError, match="AUTO_RESEARCH_SUPERSEDED"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-superseded-collection"),
            publication_context=publish,
        )
    assert len(case.daily_calls) == 2
    assert case.market._daily_acquisition_receipts == {}
    assert case.app._runtime._ledger.snapshot() == before


def test_research_capture_archives_without_granting_runtime_or_execution_receipts(acquisition_case, monkeypatch):
    case = acquisition_case
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    instruments = ("CN.SH.600000",)
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="controlled-research-only"), research_only=True,
    )
    stored = case.app._runtime._snapshot_store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    )
    proof = validate_daily_snapshot_acquisition(
        case.market, stored, instrument_ids=instruments, research_only=True,
    )
    assert proof.content_hash == stored.content_hash
    assert case.app._runtime._issued_snapshots.get(id(snapshot)) is None
    assert snapshot.content_hash not in case.market._daily_acquisition_receipts
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, stored, instrument_ids=instruments)
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SNAPSHOT_NOT_READY"):
        case.market.daily_risk_observation_marks(instruments, "2026-09-21")
    case.market.revoke_qualification_source_rights(rights[DAILY_FACTS_PURPOSE])
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, stored, instrument_ids=instruments, research_only=True)
    assert case.app._runtime._ledger.snapshot() == before


def test_paused_research_rights_stay_local_and_preserve_root_rights(acquisition_case, monkeypatch):
    from aq_next.daily_scope_source import DailyScopeSourceViewError, paused_daily_research_source_rights

    case = acquisition_case
    root_rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    owner, app = case.market, case.app
    app.control("controlled-paused-research-pause", "PAUSE")
    instruments = ("CN.SH.600000",)
    generation = owner._qualification_source_rights_generation
    original = dict(owner._qualification_source_rights_issued)
    before = app._runtime._ledger.snapshot()
    task_key = "controlled-paused-research"
    context = dict(owner=owner, resources=case.resources, application=app, instrument_ids=instruments, request_id=task_key,
                   assert_current=lambda: app._profile_lease.assert_owner())
    with paused_daily_research_source_rights(**context) as scoped:
        spec = daily_source_consumer._context(owner)[1]
        local_right = scoped(owner, spec, instruments, purpose=DAILY_FACTS_PURPOSE)
        assert local_right is not root_rights[DAILY_FACTS_PURPOSE]
        assert owner._qualification_source_rights_issued == original
        assert daily_source_consumer._current_rights(owner, spec, instruments) is root_rights[DAILY_FACTS_PURPOSE]
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_HOST_INVALID"):
            acquire_daily_snapshot_from_runtime(
                owner, SimpleNamespace(task_key=task_key), research_only=True, research_rights=lambda *_a, **_k: local_right,
            )
        snapshot = acquire_daily_snapshot_from_runtime(
            owner, SimpleNamespace(task_key=task_key), research_only=True, research_rights=scoped,
        )
        stored = app._runtime._snapshot_store.load_imported_snapshot(
            snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
        )
        assert validate_daily_snapshot_acquisition(
            owner, stored, instrument_ids=instruments, research_only=True, research_rights=scoped,
        ).research_only
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
            validate_daily_snapshot_acquisition(owner, stored, instrument_ids=instruments)
    with pytest.raises(DailyScopeSourceViewError):
        scoped(owner, spec, instruments, purpose=DAILY_FACTS_PURPOSE)
    with paused_daily_research_source_rights(**context) as later:
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
            validate_daily_snapshot_acquisition(
                owner, stored, instrument_ids=instruments, research_only=True, research_rights=later,
            )
    assert owner._qualification_source_rights_issued == original
    assert owner._qualification_source_rights_generation == generation
    assert daily_source_consumer._current_rights(
        owner, app._runtime._daily_research_spec, instruments,
    ) is root_rights[DAILY_FACTS_PURPOSE]
    assert app._runtime._ledger.snapshot() == before


def test_revocation_after_import_blocks_ready_publication_and_runtime_receipt(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    store = case.app._runtime._snapshot_store
    files_before = set(store.import_dir.glob("*.json"))
    ledger_before = case.app._runtime._ledger.snapshot()
    original_wait = daily_source_consumer.wait_for_daily_snapshot_clock
    finalizer_entries = []
    imported = []

    def revoke_after_import(owner, snapshot, *, assert_current, max_wait_seconds=5.0, on_ready=None):
        assert callable(on_ready)
        assert set(store.import_dir.glob("*.json")) - files_before
        cold = store.load_imported_snapshot(
            snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
        )
        assert cold.content_hash == snapshot.content_hash
        threshold = max(snapshot.snapshot_at, snapshot.knowledge_cutoff)
        assert threshold <= owner._reading().lower
        imported.append(snapshot)

        case.market.revoke_qualification_source_rights(rights[DAILY_FACTS_PURPOSE])
        case.market.revoke_qualification_source_rights(rights[MODEL_SOURCE_USE])

        def enter_ready_finalizer():
            finalizer_entries.append(True)
            return on_ready()

        return original_wait(
            owner, snapshot, assert_current=assert_current,
            max_wait_seconds=max_wait_seconds, on_ready=enter_ready_finalizer,
        )

    monkeypatch.setattr(
        daily_source_consumer, "wait_for_daily_snapshot_clock", revoke_after_import,
    )
    with pytest.raises(
        AnalysisSnapshotAcquisitionError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
    ):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-revoke-after-import"),
        )

    assert len(imported) == 1 and finalizer_entries == [True]
    snapshot = imported[0]
    assert set(store.import_dir.glob("*.json")) - files_before
    assert case.market._daily_acquisition_receipts == {}
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED",
    ):
        validate_daily_snapshot_acquisition(
            case.market, snapshot, instrument_ids=("CN.SH.600000",),
        )
    usage = case.resources.data_usage_status_reader()
    assert (usage["used_calls"], usage["succeeded_calls"], usage["failed_calls"],
            usage["indeterminate_calls"], usage["dispatched_calls"]) == (2, 0, 0, 2, 0)
    assert case.app._runtime._ledger.snapshot() == ledger_before


def test_expired_source_guard_cannot_publish_runtime_receipt(
    acquisition_case, monkeypatch,
):
    import json
    import time
    from types import SimpleNamespace

    import aq_next.data.paper_daily_acquisition_receipt as receipt_module
    from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard

    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    store = case.app._runtime._snapshot_store
    files_before = set(store.import_dir.glob("*.json"))
    ledger_before = case.app._runtime._ledger.snapshot()
    captured = {}
    original_finish = _DailySourceAttemptGuard.finish
    original_record = receipt_module._record_runtime_acquisition

    def capture_finish(guard, *args, **kwargs):
        result = original_finish(guard, *args, **kwargs)
        finished_at = time.monotonic()
        captured["guard"] = guard
        captured["guard_deadline_monotonic"] = guard.deadline
        captured["guard_finish_monotonic"] = finished_at
        captured["finish_remaining_seconds"] = guard.deadline - finished_at
        return result

    def expire_at_publication(owner, snapshot, guard):
        assert owner is case.market
        assert guard.closed is True
        captured["snapshot"] = snapshot
        captured["guard"] = guard
        captured["simulated_publish_monotonic"] = guard.deadline + 0.001
        captured["publish_remaining_seconds"] = -0.001
        with monkeypatch.context() as patch:
            patch.setattr(
                receipt_module, "time",
                SimpleNamespace(monotonic=lambda: captured["simulated_publish_monotonic"]),
                raising=False,
            )
            return original_record(owner, snapshot, guard)

    monkeypatch.setattr(_DailySourceAttemptGuard, "finish", capture_finish)
    monkeypatch.setattr(
        receipt_module, "_record_runtime_acquisition", expire_at_publication,
    )
    with pytest.raises(
        AnalysisSnapshotAcquisitionError, match="ANALYSIS_SOURCE_REFRESH_EXPIRED",
    ):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-expired-receipt-publication"),
        )

    snapshot = captured["snapshot"]
    assert captured["finish_remaining_seconds"] > 0
    assert captured["publish_remaining_seconds"] < 0
    assert captured["guard"].cancelled_code == "ANALYSIS_SOURCE_REFRESH_EXPIRED"
    assert captured["guard"].blockers == {"ANALYSIS_SOURCE_REFRESH_EXPIRED"}
    assert set(store.import_dir.glob("*.json")) - files_before
    stored = store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    )
    assert stored.content_hash == snapshot.content_hash
    receipt_registered = case.market._daily_acquisition_receipts.get(snapshot.content_hash) is not None
    assert not receipt_registered
    with pytest.raises(
        PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED",
    ) as rejected:
        validate_daily_snapshot_acquisition(
            case.market, snapshot, instrument_ids=("CN.SH.600000",),
        )
    ledger_unchanged = case.app._runtime._ledger.snapshot() == ledger_before
    assert ledger_unchanged
    usage = case.resources.data_usage_status_reader()
    assert (usage["used_calls"], usage["succeeded_calls"], usage["failed_calls"],
            usage["indeterminate_calls"]) == (2, 2, 0, 0)
    print("AQ_RECEIPT_DEADLINE_PROBE " + json.dumps({
        "guard_deadline_monotonic": captured["guard_deadline_monotonic"],
        "guard_finish_monotonic": captured["guard_finish_monotonic"],
        "guard_finish_remaining_seconds": captured["finish_remaining_seconds"],
        "simulated_publish_monotonic": captured["simulated_publish_monotonic"],
        "simulated_publish_remaining_seconds": captured["publish_remaining_seconds"],
        "publication_error": captured["guard"].cancelled_code,
        "receipt_registered": receipt_registered,
        "snapshot_persisted": stored.content_hash == snapshot.content_hash,
        "receipt_validator_error": rejected.value.code,
        "ledger_unchanged": ledger_unchanged,
        "data_usage": {
            key: usage[key] for key in (
                "used_calls", "succeeded_calls", "failed_calls",
                "indeterminate_calls", "dispatched_calls",
            )
        },
    }, sort_keys=True))
