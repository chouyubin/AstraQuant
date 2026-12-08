"""Live daily receipt reuse across original, currently qualified read views."""
from types import SimpleNamespace

import pytest

from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
from aq_next.data.paper_daily_source_consumer import (
    DAILY_FACTS_PURPOSE,
    daily_source_static_binding,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.snapshots import SnapshotStore
from aq_next.daily_scope_source import (
    daily_scope_account_source_view,
    require_daily_account_source_rights,
)
from aq_next.persistence.ledger import canonical
from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_preset_execution_scope import original_host_without_background_pump  # noqa: F401 - disables host pump
from test_paper_daily_acquisition import MODEL_SOURCE_USE, acquisition_case
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401 - fixture dependency


INSTRUMENT = "CN.SH.600000"


def _capture(case, monkeypatch, task_key, *, preserve_original_clock_owner=False):
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    if preserve_original_clock_owner:
        from datetime import datetime

        import aq_next.data.free_market_data as daily_transport
        from aq_next.paper_runtime_resources import WindowsNtpClock
        from aq_next.persistence.ledger import ClockReading

        if type(case.clock) is not WindowsNtpClock:
            raise AssertionError("the cold-receipt probe requires the original Windows NTP clock owner")
        reading = case.clock.commit_reading()
        if type(reading) is not ClockReading or reading.origin != case.clock.provider_id:
            raise AssertionError("the clock sample does not belong to its original provider")
        capture_time = reading.lower

        class OwnerReadingCaptureClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return capture_time.astimezone(tz) if tz is not None else capture_time

        monkeypatch.setattr(daily_transport, "datetime", OwnerReadingCaptureClock)
    else:
        _controlled_host_clock(case, monkeypatch)
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key=task_key),
    )
    return snapshot, rights


def test_live_receipt_reuses_capture_in_account_read_context_with_current_source_rights(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    snapshot, _root_rights = _capture(case, monkeypatch, "CONTROLLED-ROOT-DAILY-CAPTURE")
    receipt = validate_daily_snapshot_acquisition(
        case.market, snapshot, instrument_ids=(INSTRUMENT,),
    )
    root_spec = case.app._runtime._daily_research_spec
    root_binding = daily_source_static_binding(case.market, root_spec)
    assert receipt.binding_json == canonical(root_binding)
    assert root_binding["factory_identity"] == id(case.market._provider_factories[0])

    with daily_scope_account_source_view(
        owner=case.market, resources=case.resources, application=case.app,
        trading_day="2026-09-21",
    ) as view:
        selected_binding = daily_source_static_binding(case.market, view.spec)
        assert selected_binding["daily_read_purpose"] == "ACCOUNT_OBSERVATION"
        assert selected_binding["daily_observation_day"] == "2026-09-21"
        assert selected_binding["daily_book_version"] == view.account_context.ledger_version
        assert selected_binding["daily_book_state_digest"] == view.account_context.ledger_state_digest
        assert selected_binding != root_binding

        raw_right = require_daily_account_source_rights(case.market)
        model_field_right = require_daily_account_source_rights(
            case.market, purpose=MODEL_SOURCE_USE,
        )
        assert raw_right is not None and raw_right.purpose == DAILY_FACTS_PURPOSE
        assert model_field_right is not None and model_field_right.purpose == MODEL_SOURCE_USE
        assert validate_daily_snapshot_acquisition(
            case.market, snapshot, instrument_ids=(INSTRUMENT,),
        ) is receipt

        # Exercise the existing account consumer through its current view;
        # this still reads only the captured RAW instrument and stays unready.
        marks = case.market.daily_closing_valuation_marks((INSTRUMENT,), "2026-09-21")
        assert marks["marks"][0]["received_at"] == case.clock.value
        assert not any((view.spec.model_ready, view.spec.real_data_ready,
                        view.spec.trusted_clock_ready, view.spec.paper_fill_ready))


def test_live_receipt_rejects_uncaptured_store_revoked_rights_and_source_revision(
    acquisition_case, monkeypatch,
):
    case = acquisition_case
    snapshot, rights = _capture(case, monkeypatch, "CONTROLLED-DAILY-RECEIPT-FENCES")
    validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=(INSTRUMENT,))

    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(
            case.market, snapshot, instrument_ids=("CN.SZ.000001",),
        )

    runtime = case.app._runtime
    original_store = runtime._snapshot_store
    foreign_store = SnapshotStore(
        runtime.profile_lease.profile_root / "receipt-reuse-other-store",
        profile_lease=runtime.profile_lease,
    )
    runtime._snapshot_store = foreign_store
    try:
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
            validate_daily_snapshot_acquisition(
                case.market, snapshot, instrument_ids=(INSTRUMENT,),
            )
    finally:
        runtime._snapshot_store = original_store
    validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=(INSTRUMENT,))

    case.market.revoke_qualification_source_rights(rights[DAILY_FACTS_PURPOSE])
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=(INSTRUMENT,))

    case.market._provider_factories[0]._settings.save(
        {"provider_id": "EFINANCE", "timeout": 8},
    )
    with pytest.raises(
        ConfiguredDailyPaperError,
        match="CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED",
    ):
        validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=(INSTRUMENT,))


@pytest.mark.parametrize("daily_source_host", ["controlled_ntp_sample"], indirect=True)
def test_cold_snapshot_or_hash_dto_cannot_replace_original_live_receipt(
    acquisition_case, daily_source_host, monkeypatch,
):
    case = acquisition_case
    assert case.clock is daily_source_host[5]
    snapshot, _rights = _capture(
        case, monkeypatch, "CONTROLLED-DAILY-COLD-RECEIPT",
        preserve_original_clock_owner=True,
    )
    validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=(INSTRUMENT,))
    cold = case.app._runtime._snapshot_store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    )
    assert cold.content_hash == snapshot.content_hash

    case.market._daily_acquisition_receipts[snapshot.content_hash] = cold
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, cold, instrument_ids=(INSTRUMENT,))

    case.market._daily_acquisition_receipts[snapshot.content_hash] = {
        "content_hash": snapshot.content_hash,
        "snapshot_id": snapshot.snapshot_id,
    }
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
        validate_daily_snapshot_acquisition(case.market, cold, instrument_ids=(INSTRUMENT,))
