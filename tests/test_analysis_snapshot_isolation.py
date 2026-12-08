"""Controlled interleaving on the original producer, Runtime and SnapshotStore."""
from types import SimpleNamespace

import aq_next.data.free_market_data as daily
from aq_next.data.snapshots import SnapshotStore

from test_analysis_snapshot_refresh import AT, _cold, refresh_case  # noqa: F401 - shared fixture


def test_ordinary_snapshot_can_interleave_analysis_without_sharing_diagnostics(refresh_case, monkeypatch):
    case = refresh_case
    ordinary_provider = daily.EfinanceAshareProvider()
    case.market.provider = ordinary_provider
    case.market._financials_provider = None
    original_document = daily.EfinanceAshareProvider.snapshot_document
    nested = []
    inside_analysis = False

    def interleave_analysis(*args, **kwargs):
        nonlocal inside_analysis
        if not inside_analysis:
            # Ordinary capture has computed its missing-financial issue and
            # made two daily calls. Run the other real entry before it saves.
            assert case.market.last_financial_issues == ("FINANCIALS_MISSING",)
            assert case.market.last_snapshot_provider_call_count == 2
            inside_analysis = True
            try:
                nested.append(case.refresh())
            finally:
                inside_analysis = False
            assert case.market.last_snapshot_provider_call_count == 2
            assert case.market.last_financial_issues == ("FINANCIALS_MISSING",)
        return original_document(*args, **kwargs)

    monkeypatch.setattr(daily.EfinanceAshareProvider, "snapshot_document", staticmethod(interleave_analysis))

    ordinary = case.market.snapshot(SimpleNamespace(task_key="CONTROLLED_ORDINARY_CAPTURE"))

    assert len(nested) == 1 and nested[0]["status"] == "SAVED", nested
    analysis = _cold(case, nested[0])
    cold_ordinary = SnapshotStore(case.store.import_dir, profile_lease=case.lease).load_imported_snapshot(
        ordinary.content_hash, knowledge_cutoff=AT,
    )
    assert ordinary.content_hash != analysis.content_hash
    assert cold_ordinary.source.research_input_issues == ("FINANCIALS_MISSING",)
    assert cold_ordinary.financials == ()
    assert analysis.source.research_input_issues == () and len(analysis.financials) == 1
    assert "FINANCIALS_MISSING" not in nested[0]["limitations"]
    assert len(case.daily_calls) == 4 and len(case.financial_transport.calls) == 1
    assert len(case.settled_after_save) == 3
    assert case.market.last_snapshot_provider_call_count == 2
    assert case.market.provider is ordinary_provider
    assert len(list(case.store.import_dir.glob("*.json"))) == 2


def test_analysis_uses_local_issues_after_another_cycle_changes_last_diagnostics(refresh_case, monkeypatch):
    case = refresh_case
    original_document = daily.EfinanceAshareProvider.snapshot_document
    case.market.last_financial_issues = ("CONTROLLED_PRIOR_CYCLE",)
    case.market.last_snapshot_provider_call_count = 73
    case.market.last_market_data_missing_instruments = ("CN.BJ.920001",)
    hook_calls = []

    def interleave_other_diagnostics(*args, **kwargs):
        # Reaching the actual serializer must not have reset/incremented the
        # ordinary diagnostics or published analysis's financial success there.
        assert case.market.last_financial_issues == ("CONTROLLED_PRIOR_CYCLE",)
        assert case.market.last_snapshot_provider_call_count == 73
        assert case.market.last_market_data_missing_instruments == ("CN.BJ.920001",)
        hook_calls.append(kwargs["snapshot_id"])
        case.market.last_financial_issues = ("CONTROLLED_OTHER_CYCLE",)
        case.market.last_snapshot_provider_call_count = 91
        case.market.last_market_data_missing_instruments = ("CN.BJ.920002",)
        return original_document(*args, **kwargs)

    monkeypatch.setattr(daily.EfinanceAshareProvider, "snapshot_document", staticmethod(interleave_other_diagnostics))

    result = case.refresh()

    assert result["status"] == "SAVED", result
    assert len(hook_calls) == 1
    cold = _cold(case, result)
    assert cold.source.research_input_issues == () and len(cold.financials) == 1
    assert not {"CONTROLLED_PRIOR_CYCLE", "CONTROLLED_OTHER_CYCLE"}.intersection(result["limitations"])
    assert case.market.last_financial_issues == ("CONTROLLED_OTHER_CYCLE",)
    assert case.market.last_snapshot_provider_call_count == 91
    assert case.market.last_market_data_missing_instruments == ("CN.BJ.920002",)
    assert case.market.provider is None
    assert len(case.daily_calls) == 2 and len(case.financial_transport.calls) == 1
    assert len(case.settled_after_save) == 3
