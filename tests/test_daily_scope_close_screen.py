from datetime import datetime
from types import SimpleNamespace

from aq_next.paper_runtime_resources import _AllMarketResearchScopeResolver
from test_daily_close_quote_screen import _directory, _row


def _resolver(*, quote_factory=None, clock=None):
    return _AllMarketResearchScopeResolver(
        symbols=("000001.SZ", "600000.SH"),
        catalog_binding={"catalog_digest": "a" * 64},
        quote_provider_factory=quote_factory or (lambda: None),
        clock=clock or (lambda: None),
        model_client=SimpleNamespace(),
        research_universe_max=8,
        snapshot_ready=True,
        daily_close_screening=True,
    )


def test_daily_scope_requires_current_original_task_view_before_any_provider_call():
    calls = {"quote": 0, "clock": 0}

    def quote_factory():
        calls["quote"] += 1
        raise AssertionError("quote provider must not be constructed")

    def clock():
        calls["clock"] += 1
        raise AssertionError("clock must not be read")

    resolver = _resolver(quote_factory=quote_factory, clock=clock)
    task = object()
    selected, metadata = resolver(task, {}, daily_scope_task=task)

    assert selected == ()
    assert metadata["reason_code"] == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
    assert metadata["daily_scope_source_view"] == "NOT_CURRENT"
    assert metadata["daily_scope_source_authority"] is False
    assert metadata["spot_directory_request_count"] == 0
    assert metadata["detail_snapshot_provider_request_count"] == 0
    assert calls == {"quote": 0, "clock": 0}


def test_daily_scope_close_screen_retains_root_catalog_and_turnover_order():
    # This is the existing pure screen over a controlled directory. It issues
    # no SOURCE right and does not exercise provider acquisition.
    root_symbols = ("000001.SZ", "600000.SH")
    resolver = _resolver()
    directory = _directory([
        _row("000001.SZ", time_text="2026-09-26T01:31:00Z", turnover="500"),
        _row("600000.SH", time_text="2026-09-26T07:00:00Z", turnover="1000"),
        _row("000002.SZ", time_text="2026-09-26T07:00:00Z", turnover="99999"),
    ])

    screened = resolver._screen_authorized_directory(
        directory,
        as_of=datetime.fromisoformat("2026-09-26T16:00:00+08:00"),
    )

    assert resolver._symbols == root_symbols
    assert screened["authorization_catalog_digest"] == "a" * 64
    assert screened["candidate_symbols"] == ["600000.SH", "000001.SZ"]
    assert screened["complete_daily_bar"] is False
    assert screened["paper_data_eligible"] is False
    assert screened["execution_authority"] is False


def test_omitting_daily_scope_task_keeps_the_original_root_refusal_shape():
    calls = {"quote": 0, "clock": 0}

    def quote_factory():
        calls["quote"] += 1
        raise AssertionError("unqualified root scope must not fetch")

    def clock():
        calls["clock"] += 1
        raise AssertionError("unqualified root scope must not read clock")

    resolver = _resolver(quote_factory=quote_factory, clock=clock)
    task = SimpleNamespace(preset_activation_binding=None)
    selected, metadata = resolver(task, {})

    assert selected == ()
    assert metadata["reason_code"] == "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
    assert metadata["authorization_catalog_digest"] == "a" * 64
    assert "daily_scope_source_view" not in metadata
    assert calls == {"quote": 0, "clock": 0}


def test_runner_bridge_requires_scoped_source_instead_of_root_fallback():
    from aq_next.paper_application import _resolve_task_research_scope
    from aq_next.paper_scheduler import ScheduledPaperResearch

    calls = []

    def forbidden():
        calls.append(True)
        raise AssertionError("an unowned task cannot read clock or quotes")

    resolver = _resolver(quote_factory=forbidden, clock=forbidden)
    task = ScheduledPaperResearch(
        task_key="controlled-daily-screen-task", schedule_id="controlled-screen",
        manifest_version=1, manifest_digest="b" * 64, calendar_id="controlled-screen",
        scheduled_for="2026-11-06T16:00:00+08:00",
        clock_lower="2026-11-06T16:00:00+08:00",
        clock_upper="2026-11-06T16:00:00+08:00", clock_origin="CONTROLLED",
        mode="PAPER_RESEARCH", daily_scope_binding_json="CONTROLLED_DATA_NOT_AUTHORITY",
    )
    selected, metadata = _resolve_task_research_scope(
        resolver, task, {}, preset_activation=None, daily_scope_task=task,
    )
    assert selected == ()
    assert metadata["reason_code"] == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"
    assert metadata["daily_scope_source_authority"] is False
    assert metadata["spot_directory_request_count"] == 0
    root_selected, root_metadata = _resolve_task_research_scope(
        resolver, task, {}, preset_activation=None,
    )
    assert root_selected == ()
    assert root_metadata["reason_code"] == "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
    assert "daily_scope_source_view" not in root_metadata
    assert calls == []
