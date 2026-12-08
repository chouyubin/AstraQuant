"""Controlled first use of the original non-executing acquisition pipeline.

The existing CONFIG/6 assembly fixture supplies a controlled account binding.
Only wire transports, time boundaries and explicit acquisition entitlement are
controlled; App, Resources, producer, DATA usage, Runtime and Store stay real.
This does not establish production entitlement or model-input permission.
"""
from datetime import datetime, timedelta
from functools import partial
import json
import multiprocessing
import subprocess

import pytest
import requests

import aq_next.data.analysis_efinance_worker as efinance_worker
import aq_next.data.free_market_data as daily
import aq_next.data.observed_financials as financial
import aq_next.paper_account_config as config
import aq_next.paper_runtime_resources as resource_module
import test_paper_application_config6_static_open as account_fixture
from aq_next.paper_application import open_assembled_paper_application, spec_from_account_configuration
from aq_next.research.limited_sources import collect_saved_analysis_sources
from test_observed_financials import _response, _row
from test_paper_account_config_v6_static import _minimal6


AT = datetime.fromisoformat("2026-10-24T11:00:00+08:00")
SYMBOL = "CN.SH.600000"


def _controlled_efinance_worker_entry(connection, query, timeout_seconds, *, source_time, wire_log):
    # Windows spawn imports a fresh module: patch only the child's wire call,
    # then retain the original query validation and READY/ACK/response protocol.
    from aq_next.data.analysis_efinance_worker import _efinance_worker_entry

    def history_transport(_session, url, *, params, **kwargs):
        assert url == daily._EASTMONEY_HISTORY_URL
        assert kwargs["verify"] is True and kwargs["allow_redirects"] is False
        assert params["klt"] == "101" and params["secid"] == "1.600000"
        wire_log.append(("MARKET", params["fqt"]))
        source_time[0] += 2
        price = "10" if params["fqt"] == "0" else "9"
        body = json.dumps({"rc": 0, "data": {
            "code": "600000", "market": 1, "name": "CONTROLLED SOURCE",
            "klines": [f"2026-10-23,{price},{price},{price},{price},12,12000,0,0,0,0.5"],
        }}).encode("utf-8")
        response = requests.Response()
        response.status_code, response.url = 200, url
        response._content, response._content_consumed = body, True
        return response

    original_get = requests.Session.get
    requests.Session.get = history_transport
    try:
        _efinance_worker_entry(connection, query, timeout_seconds)
    finally:
        requests.Session.get = original_get


@pytest.fixture
def source_transport_ipc():
    # Only these test-owned proxies cross the process boundary. The original
    # clock, Lease, entitlement and gate callbacks remain in the parent.
    with multiprocessing.get_context("spawn").Manager() as manager:
        yield manager.list([0.0]), manager.list()


def _open_original_app(tmp_path, monkeypatch, *, monotonic):
    # Select the bundled source through the original derived configuration,
    # rather than replacing the resource wrapper or a provider factory.
    def selected_request(*, account_id, initial_cash):
        request = _minimal6(account_id=account_id)
        request["data_binding_id"] = "EFINANCE"
        return config.derive_account_request(request, account_id=account_id, initial_cash=initial_cash)

    monkeypatch.setattr(account_fixture, "_derive6", selected_request)
    profile, lease, bootstrap, configuration = account_fixture._make_account(
        tmp_path, monkeypatch, "controlled-source-first-use",
    )
    resources = resource_module.build_product_runtime_resources(
        profile, configuration, profile_lease=lease,
    )
    clock = resources.ledger_clock
    assert type(clock) is resource_module.WindowsNtpClock
    clock._monotonic = lambda: monotonic[0]
    clock._utcnow = lambda: AT + timedelta(seconds=monotonic[0])
    clock._sampled_at_monotonic = monotonic[0]
    clock._sampled_at_utc = AT
    spec = spec_from_account_configuration(
        configuration, model_grant_id=configuration["model_grant_id"],
        model_grant_version=configuration["model_grant_version"],
        model_account_id=configuration["model_account_id"], model_name=configuration["model_name"],
        model_provider_id=configuration["model_provider_id"],
        real_data_ready=resources.data_ready, model_ready=resources.model_ready,
        trusted_clock_ready=resources.trusted_clock_ready, paper_fill_ready=resources.paper_fill_ready,
    )
    # Drive the actual App entrypoint synchronously. No background worker is
    # replaced, and no financial control or readiness flag is promoted.
    app = open_assembled_paper_application(
        profile_dir=profile, profile_lease=lease, spec=spec,
        snapshot_store=resources.snapshot_store, budget_client=resources.budget_client,
        ledger_clock=clock, research_clock=resources.research_clock,
        snapshot_resolver=resources.snapshot_resolver,
        price_resolver=resources.price_resolver, valuation_resolver=resources.valuation_resolver,
        event_resolver=resources.event_resolver, resource_closers=resources.closers,
        resource_close_cursor=resources.close_cursor, graph_runner=resources.graph_runner,
        readiness_capability=resources.readiness_capability,
        team_runner=resources.research_team_runner,
        team_runner_factory=resources.research_team_runner_factory,
        team_record_store=resources.research_team_record_store,
        research_team_readiness=resources.research_team_readiness,
        research_scope_resolver=resources.research_scope_resolver, auto_tick=False,
    )
    app._bind_runtime_qualification_owner(resources)
    return app, resources, lease, bootstrap


def test_first_use_collects_without_financial_enable_and_waits_for_next_cutoff(
    tmp_path, monkeypatch, source_transport_ipc,
):
    monotonic, wires = source_transport_ipc
    ntp_calls, preflights = [], []

    def ntp_transport(command, **kwargs):
        assert command[0] == "w32tm" and kwargs.get("shell") is False
        ntp_calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout=b"11:00:00, +0.000s\n", stderr=b"")

    class ControlledDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = AT + timedelta(seconds=monotonic[0])
            return value if tz is None else value.astimezone(tz)

    def financial_transport(url, params, *, deadline_monotonic, monotonic, assert_current=None):
        assert url == financial.ENDPOINT and params["filter"] == '(SECUCODE="600000.SH")'
        assert callable(assert_current)
        assert_current()
        wires.append(("FINANCIAL", "REPORT"))
        # Advance the same bounded source clock after the response arrives.
        source_time[0] += 2
        assert_current()
        return _response([_row()])

    source_time = monotonic
    monkeypatch.setattr(resource_module.subprocess, "run", ntp_transport)
    monkeypatch.setattr(daily, "datetime", ControlledDateTime)
    monkeypatch.setattr(efinance_worker, "_efinance_worker_entry", partial(
        _controlled_efinance_worker_entry, source_time=monotonic, wire_log=wires,
    ))
    monkeypatch.setattr(financial, "_run_bounded_financial_request", financial_transport)
    app, resources, lease, bootstrap = _open_original_app(tmp_path, monkeypatch, monotonic=monotonic)
    try:
        clock, store, runtime = resources.ledger_clock, resources.snapshot_store, app._runtime
        initial_status = app.status()
        ledger_before = runtime._ledger.snapshot()
        session_before = dict(runtime._session_metadata)
        assert initial_status["status"] == "NOT_READY"
        assert ledger_before["new_enabled"] is False
        assert app._scheduler.status()["plan_state"] == "ACTIVE"
        assert app.spec.trusted_clock_ready is False  # Full execution remains unqualified.
        assert clock.status()["trusted"] is True and resources.trusted_clock_ready is True
        assert resources.analysis_provider_factories == (daily.EfinanceAshareProvider,)
        assert store.list_model_input_candidates()["candidates"] == []
        assert runtime._issued_snapshots == {} and list(wires) == []
        assert resources.research_team_runner_factory is None

        def current_clock():
            return app._research_observation_clock()

        # The production default has no entitlement callback. Selection alone
        # must not create even the first provider request or DATA reservation.
        denied = app._run_source_refresh_if_due(current_clock())
        assert denied["status"] == "NOT_READY", denied
        assert denied["reason_code"] == "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED"
        assert list(wires) == [] and store.list_model_input_candidates()["candidates"] == []

        def controlled_entitlement(request):
            assert request["instrument_id"] == SYMBOL
            assert request["domain"] in {"MARKET", "FINANCIAL"}
            assert request["analysis_instrument_ids"] == [SYMBOL]
            preflights.append(dict(request))
            return {"scope": "CONTROLLED_ACQUISITION_ONLY", "provider_id": request["provider_id"],
                    "provider_contract_id": request["provider_contract_id"],
                    "rights_generation": "controlled-test-entitlement-1"}

        resources.analysis_source_preflight = controlled_entitlement
        monotonic[0] += 70  # Reach the durable retry due; no manual due override.
        analysis_clock = current_clock()
        saved = app._run_source_refresh_if_due(analysis_clock)
        assert saved["status"] == "SAVED", saved
        assert list(wires) == [("MARKET", "0"), ("MARKET", "1"), ("FINANCIAL", "REPORT")]
        assert preflights and ntp_calls
        cutoff = datetime.fromisoformat(saved["knowledge_cutoff"])
        assert cutoff > analysis_clock.upper
        assert saved["model_input_authorized"] is saved["trade_eligible"] is saved["hold_eligible"] is False
        assert saved["orders_created"] == 0
        usage = resources.data_usage_status_reader()
        assert usage["kind"] == "DATA" and usage["used_calls"] == usage["succeeded_calls"] == 3
        assert usage["dispatched_calls"] == usage["failed_calls"] == usage["indeterminate_calls"] == 0

        context = app._limited_analysis_snapshot_context(resources)
        assert saved["snapshot_content_hash"] in context["snapshot_hashes"]
        assert context["snapshot_cutoffs"][saved["snapshot_content_hash"]] == cutoff
        snapshot = store.load_imported_snapshot(saved["snapshot_content_hash"], knowledge_cutoff=cutoff)
        assert snapshot.snapshot_id == saved["snapshot_id"]
        assert any(item[0].content_hash == snapshot.content_hash for item in runtime._issued_snapshots.values())
        assert snapshot.raw_prices and snapshot.financials

        def collect(at):
            return collect_saved_analysis_sources(
                snapshot_store=store, profile_lease=lease, application=app,
                registry=resources.snapshot_model_input_registry,
                account_id=app.spec.account_id, configuration_digest=app.spec.account_configuration_digest,
                instrument_ids=(SYMBOL,), snapshot_hashes=context["snapshot_hashes"],
                snapshot_ids=context["snapshot_ids"], snapshot_cutoffs=context["snapshot_cutoffs"],
                knowledge_cutoff=at, required_uses=("LOCAL_MODEL_INPUT", "REMOTE_MODEL_INPUT"),
            )

        original_cut = collect(analysis_clock.lower)
        assert all(row["status"] == "NOT_PROVIDED" and row["value"] is None
                   and "FUTURE_DATA_EXCLUDED" in row["limitations"] for row in original_cut["entries"])
        monotonic[0] += 2
        next_clock = current_clock()
        assert next_clock.lower >= cutoff
        next_cut = collect(next_clock.lower)
        assert all(row["status"] == "NOT_QUALIFIED" and row["value"] is None
                   and row["model_input_authorized"] is False for row in next_cut["entries"])
        assert all("SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED" in row["limitations"]
                   for row in next_cut["entries"])
        assert runtime._ledger.snapshot() == ledger_before
        assert runtime._session_metadata == session_before
        assert app._scheduler.status()["last_task_key"] is None
        assert app._scheduler.read_research_followup(
            "SOURCE_REFRESH", app.spec.account_id, app.spec.account_configuration_digest,
        )["report"]["status"] == "SAVED"
        assert app.spec.real_data_ready is app.spec.model_ready is app.spec.paper_fill_ready is False
    finally:
        app.close()
        bootstrap.close()
        lease.close()
