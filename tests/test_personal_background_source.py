"""CONFIG/7 background SOURCE chain on original personal owners, offline."""

from test_personal_manual_order import (
    _install_controlled_manual_daily_source,
    _install_controlled_manual_news_transport,
    personal_manual_case,
)


def test_original_config7_background_source_saves_bound_snapshot_and_checkpoint(
    personal_manual_case, monkeypatch,
):
    from datetime import date, datetime

    from aq_next.data import baostock_observed_financials as financials
    from aq_next.data import paper_daily_acquisition, paper_daily_acquisition_receipt
    from test_baostock_observed_financials import _body

    case = personal_manual_case
    app, resources, scheduler = case.app, case.resources, case.app._scheduler
    stages = []

    def mark(stage):
        if stage not in stages:
            stages.append(stage)
            print("PERSONAL_BACKGROUND_SOURCE_STAGE " + stage, flush=True)

    def observe(owner, name, stage, check, *, on_result=None):
        original = getattr(owner, name)

        def wrapped(*args, **kwargs):
            result = original(*args, **kwargs)
            check(result)
            if on_result is not None:
                on_result(result)
            mark(stage)
            return result

        monkeypatch.setattr(owner, name, wrapped)

    news_transport = _install_controlled_manual_news_transport(case, monkeypatch)
    _install_controlled_manual_daily_source(case, monkeypatch)
    financial_requests = []

    def controlled_financial(request, *, deadline, before_send):
        before_send()
        financial_requests.append(dict(request))
        response = _body(statDate="2026-09-30", pubDate="2026-10-25")
        response["request"] = dict(request)
        return financials._encode(response)

    monkeypatch.setattr(financials, "_fetch_guarded", controlled_financial)

    listings = []
    news_preparations = []
    source_preparations = []
    acquired_snapshots = []
    receipt_rows = []

    def listing_observed(value):
        assert value.get("status") == "OBSERVED", value

    def news_prepared(value):
        assert value.get("prepared"), value

    observe(
        resources, "_prepare_personal_listing_observation", "LISTING_OBSERVED",
        listing_observed, on_result=listings.append,
    )
    observe(
        resources, "_prepare_personal_news_observation", "NEWS_PREPARED",
        news_prepared, on_result=news_preparations.append,
    )

    def prepared(value):
        assert value["status"] == "PREPARED", value
        assert value["qualification"] == "PERSONAL_RESEARCH", value
        assert value["execution_authority"] is False, value
        assert value["listing_observation"]["status"] == "OBSERVED", value
        assert value["news_preparation"]["prepared"], value

    observe(
        resources, "prepare_personal_research_sources", "SOURCE_PREPARED",
        prepared, on_result=source_preparations.append,
    )

    observe(
        paper_daily_acquisition, "acquire_daily_snapshot_from_runtime", "DAILY_SNAPSHOT_ACQUIRED",
        lambda _value: None, on_result=acquired_snapshots.append,
    )

    original_validate = paper_daily_acquisition_receipt.validate_daily_snapshot_acquisition

    def validate_receipt(owner, snapshot, *, instrument_ids):
        receipt = original_validate(owner, snapshot, instrument_ids=instrument_ids)
        receipt_rows.append((snapshot, receipt))
        mark("DAILY_RECEIPT_VALIDATED")
        return receipt

    monkeypatch.setattr(
        paper_daily_acquisition_receipt, "validate_daily_snapshot_acquisition", validate_receipt,
    )

    original_checkpoint = scheduler.record_research_followup

    def record_checkpoint(*args, **kwargs):
        result = original_checkpoint(*args, **kwargs)
        if (kwargs.get("kind") == "SOURCE_REFRESH"
                and result.get("report", {}).get("status") == "SAVED"):
            mark("APP_CHECKPOINT_SAVED")
        return result

    monkeypatch.setattr(scheduler, "record_research_followup", record_checkpoint)

    assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert case.bootstrap.paper_application is app
    assert case.bootstrap._paper_resources is resources
    assert resources.snapshot_resolver.__self__ is case.market
    assert app._runtime.profile_lease is case.lease
    assert app._auto_tick is False
    assert app._scheduler_thread is app._research_thread is app._source_thread is None
    assert scheduler.status()["plan_state"] == "ACTIVE"
    ledger_before = app._runtime.read_ledger()
    assert ledger_before["orders"] == {}
    assert ledger_before["new_enabled"] is False
    assert app._runtime_qualified_capability is None
    mark("BOOTSTRAP_CONFIG7_READY")

    report = app._run_source_refresh_if_due(app._research_observation_clock())
    assert report["status"] == "SAVED", report
    assert report["source_kind"] == "DAILY_MARKET_SNAPSHOT", report
    assert report["acquired"] is True, report
    for key in ("model_input_authorized", "trade_eligible", "hold_eligible"):
        assert report[key] is False, report
    assert report["orders_created"] == 0, report

    assert len(listings) == len(news_preparations) == len(source_preparations) == 1
    assert listings[0]["status"] == "OBSERVED"
    assert news_preparations[0]["prepared"]
    assert news_transport.events
    assert case.directory_fetches
    assert financial_requests
    assert len(acquired_snapshots) == 1
    acquired = acquired_snapshots[0]
    assert acquired.snapshot_id == report["snapshot_id"]
    assert acquired.content_hash == report["snapshot_content_hash"]
    assert acquired.knowledge_cutoff.isoformat() == report["knowledge_cutoff"]
    assert report["market_input_day"] == "2026-11-04"
    assert report["market_input_day"] in app.spec.calendar_days
    cutoff = datetime.fromisoformat(report["knowledge_cutoff"])
    bar = acquired.raw_bar("CN.SH.600000", date.fromisoformat(report["market_input_day"]))
    assert bar.available_at <= cutoff

    matching_receipts = [
        receipt for snapshot, receipt in receipt_rows
        if snapshot.content_hash == report["snapshot_content_hash"]
        and receipt.snapshot_id == report["snapshot_id"]
    ]
    assert matching_receipts
    receipt = matching_receipts[-1]
    assert receipt._owner is case.market
    assert receipt._store is app._runtime._snapshot_store
    assert receipt._lease is case.lease
    assert "CN.SH.600000" in receipt.scope
    assert "CN.SH.600000" in receipt.listing_scope
    assert "CN.SH.600000" in receipt.financial_scope
    assert receipt.data_usage_ids

    checkpoint = scheduler.read_research_followup(
        "SOURCE_REFRESH", app.spec.account_id, app.spec.account_configuration_digest,
    )
    assert checkpoint is not None
    saved = checkpoint["report"]
    assert saved["status"] == "SAVED"
    for key in ("snapshot_id", "snapshot_content_hash", "knowledge_cutoff", "market_input_day"):
        assert saved[key] == report[key]
    for key in ("model_input_authorized", "trade_eligible", "hold_eligible"):
        assert saved[key] is False
    assert saved["orders_created"] == 0
    assert ledger_before == app._runtime.read_ledger()
    assert app._runtime.read_ledger()["orders"] == {}
    assert app._runtime_qualified_capability is None
    assert stages == [
        "BOOTSTRAP_CONFIG7_READY",
        "LISTING_OBSERVED", "NEWS_PREPARED", "SOURCE_PREPARED",
        "DAILY_SNAPSHOT_ACQUIRED", "DAILY_RECEIPT_VALIDATED",
        "APP_CHECKPOINT_SAVED",
    ]
