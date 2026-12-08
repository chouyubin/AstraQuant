"""Original committed-order reader integration with controlled unit data.

The accepted order uses the original personal PaperApplication owner. Daily
bars use the original acquisition path with an explicitly controlled transport.
"""

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.daily_scope_source import (
    current_daily_scope_source_view, daily_scope_order_source_view,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.persistence.ledger import canonical
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal
from test_daily_source_consumer_binding import _controlled_catalog
from test_personal_manual_order import (
    _enable as _enable_personal_manual,
    _persist_controlled_manual_scheduler_round,
    personal_manual_case as _personal_manual_case_fixture,
)
from test_paper_application_manual_preview import _confirm_request, _paper_preview_request


class _ControlledClockAnchor:
    """Test input that advances the bound original clock through its sampler."""

    def __init__(self, clock, sample_source):
        self._sample_source = sample_source
        self._clock = None
        self.bind(clock)

    @property
    def value(self):
        return self._clock.commit_reading().lower.isoformat()

    @value.setter
    def value(self, instant):
        self._sample_source.advance_to(self._clock, instant)

    def bind(self, clock):
        self._sample_source.bind(clock)
        self._clock = clock


@pytest.fixture
def committed_order_personal_case(tmp_path, monkeypatch):
    from types import SimpleNamespace

    generator = _personal_manual_case_fixture.__wrapped__(
        tmp_path, monkeypatch,
        SimpleNamespace(param={"initial_at": "2026-11-03T15:55:00+08:00"}),
    )
    case = next(generator)
    try:
        yield case
    finally:
        generator.close()


@pytest.fixture
def committed_order_host(committed_order_personal_case, monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace

    import test_free_four_board_directory as directory

    case = committed_order_personal_case
    original_clock = case.resources.ledger_clock
    initial_reading = original_clock()
    host_clock = _ControlledClockAnchor(original_clock, case.clock_sample_source)
    target = datetime.fromisoformat("2026-11-03T16:00:02+08:00")
    assert initial_reading.upper <= target
    host_clock.value = target.isoformat()
    # Keep the original official listing producer's controlled observation
    # timestamp no later than the manual request being accepted.
    monkeypatch.setattr(directory, "NOW", datetime.fromisoformat("2026-11-03T16:29:00+08:00"))

    owner = _enable_personal_manual(case)
    scheduler_round_key = _persist_controlled_manual_scheduler_round(case)
    host_clock.value = "2026-11-03T16:30:00+08:00"
    assert case.app._scheduler.current_round_key(case.resources.ledger_clock()) == scheduler_round_key
    prepared = case.resources._prepare_personal_listing_observation(
        application=case.app, profile_lease=case.lease,
        assert_current=case.app._assert_manual_order_admission,
        assert_wait_current=case.app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED", prepared
    host = SimpleNamespace(
        bootstrap=case.bootstrap, application=case.app, resources=case.resources,
        market=case.market, settings=case.settings, clock=host_clock,
        scope=case.scope, personal_case=case, manual_owner=owner,
        scheduler_round_key=scheduler_round_key,
    )
    _personal_daily_snapshot(host, monkeypatch, "2026-11-03")

    app, runtime = host.application, host.application._runtime
    command_key = "controlled-old-order-accept"
    request_body = _paper_preview_request(
        app, command_key, "SUBMIT", instrument_id="CN.SH.600000",
        side="BUY", quantity=100, limit_price="10.00",
    )
    shown = app.preview_manual_order(request=request_body)
    assert shown["status"] == "PREVIEW_READY", shown
    accepted = app.confirm_manual_order_preview(
        request=_confirm_request(shown, command_key),
    )
    assert accepted["status"] == "ACCEPTED", accepted
    order_id = accepted["operation_receipt"]["order_id"]
    ledger = runtime._ledger
    raw_coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    plans = raw_coordinator.manual_order_plans(command_key=command_key)
    session_receipt = runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    )
    assert len(plans) == 1 and plans[0]["command_key"] == command_key
    assert (ledger.snapshot()["orders"][order_id]["state"] == "ACCEPTED"
            and session_receipt is not None)
    assert ledger.require_risk_admission is True
    return host, order_id


def _personal_daily_snapshot(host, monkeypatch, trade_day):
    """Acquire one controlled AKShare snapshot through the original producer."""
    from datetime import date
    from decimal import Decimal
    import json
    from types import SimpleNamespace

    from aq_next.data import analysis_akshare_worker as worker
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID
    from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
    from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
    from aq_next.data.snapshot_model_input import _canonical
    from aq_next.data.snapshot_source_evidence import (
        SourceResponseCapture, _capture_metadata, _project_ak_response,
    )
    from test_personal_research_source import _issue

    case = host.personal_case
    prepared = case.resources._prepare_personal_listing_observation(
        application=case.app, profile_lease=case.lease,
        assert_current=case.app._assert_manual_order_admission,
        assert_wait_current=case.app._assert_manual_order_admission,
    )
    assert prepared["status"] == "OBSERVED", prepared
    for purpose in (
        "DAILY_PAPER_FACTS", "MODEL_QUALIFICATION", "DAILY_FINANCIAL_INPUT",
        "DAILY_LISTING_FACTS",
    ):
        _issue(case, purpose=purpose)

    def daily(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        proxy = worker._AttemptRequests(None, dict(
            symbols=symbols, begin=begin, end=end, adjusted=adjusted,
            upstream_policy=upstream_policy, timeout_seconds=5,
        ))
        rows = []
        for symbol in symbols:
            assert begin <= trade_day <= end, (begin, trade_day, end)
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            identity = proxy._identity(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
                {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"},
            )
            with attempt_guard(identity) as check:
                check()
                body = {"data": {ticker: {"qfqday" if adjusted else "day": [[
                    trade_day, "10", "10", "10", "10", "1200", "unused", "0.29", "2.53",
                ]]}}}
                capture = SourceResponseCapture(
                    AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID, "TENCENT",
                    "CN." + exchange + "." + code,
                    "RESEARCH_ADJUSTED" if adjusted else "RAW",
                    (("kline_dayqfq2026=" if adjusted else "kline_day2026=")
                     + json.dumps(body)).encode(),
                    case.clock().lower.isoformat(), case.clock().upper.isoformat(),
                    case.resources.ledger_clock.provider_id,
                )
                _capture_metadata(capture)
                indexed, _ = _project_ak_response(body, capture, "AKSHARE_TX")
                raw = indexed[trade_day][0]
                rows.append(DailyQuote(
                    capture.instrument_id, symbol, code, date.fromisoformat(trade_day),
                    *(Decimal(str(raw[key])) for key in ("open", "high", "low", "close")),
                    int(raw["volume"]),
                    "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX",
                    source="TENCENT", provider_id=AKSHARE_PROVIDER_ID,
                    provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID, upstream="TENCENT",
                    raw_row_sha256=canonical_row_sha256(raw),
                    amount_cny=Decimal(str(raw["amount"])),
                    turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                    source_row_json=_canonical(raw), source_response=capture,
                ))
                check.validate_result()
        return tuple(rows)

    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", daily)
    return acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key=f"CONTROLLED-PERSONAL-DAILY:{trade_day}"),
        symbols=("600000.SH",), daily_range=(trade_day, trade_day),
        include_financials=False, include_listing_facts=True,
    )


def _publish_future_data_scope(host, *, universe_items=None):
    app = host.application
    root = root_daily_scope_version(app.spec)
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store, account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id, parent_policy=root.policy,
        calendar_id=root.calendar_id, trading_days=root.trading_days,
        universe_id=root.universe_id, schedule=app.spec.schedule,
        proposals=_proposals(
            root.policy, calendar=_calendar_proposal(current_id=root.calendar_id),
            universe=_universe_proposal(
                root.policy, current_id=root.universe_id,
                **({"items": universe_items} if universe_items is not None else {}),
            ),
        ),
    )
    _register_and_bind(
        app._runtime._ledger, draft.policy_draft.policy,
        draft.policy_draft.calendar_id, draft.policy_draft.trading_days,
        command_key="controlled-old-order-future-bind", application=app,
    )
    app._scheduler.install_manifest("controlled-old-order-future-install", draft.schedule)
    return draft


def test_original_resolve_order_reads_frozen_scope_after_new_scope_and_model_revoke(committed_order_host, monkeypatch):
    host, order_id = committed_order_host
    app, market = host.application, host.market
    host.clock.value = "2026-11-04T16:30:00+08:00"
    _personal_daily_snapshot(host, monkeypatch, "2026-11-04")
    host.clock.value = "2026-11-05T16:30:00+08:00"
    future = _publish_future_data_scope(host)
    ledger = app._runtime._ledger
    before = canonical(ledger.snapshot())
    head = app._scheduler._read_verified()["head"]
    _controlled_catalog(monkeypatch, market)
    host.resources._runtime_qualification_owner.revoke()
    order = ledger.snapshot()["orders"][order_id]
    with daily_scope_order_source_view(
        owner=market, resources=host.resources, application=app, order_id=order_id,
    ) as view:
        assert view.task is None and view.purpose == "COMMITTED_ORDER"
        assert view.order_context.execution_policy is ledger.policies[order["terms"]["policy_id"]]
        assert view.spec.calendar_id == order["terms"]["calendar_id"]
        assert view.spec.calendar_id != future.schedule.calendar_id
    event = market.resolve_order(order)
    assert event["kind"] == "EVENT"
    assert event["target_date"] == order["terms"]["target_date"] == "2026-11-04"
    assert event["execution_policy_digest"] == order["execution_policy_digest"]
    assert event["source_volume_unit"] == "SHARE"
    assert current_daily_scope_source_view(market) is None
    assert canonical(ledger.snapshot()) == before
    assert app._scheduler._read_verified()["head"] == head
    assert host.resources._runtime_qualification_owner._published is None


def test_before_complete_bar_needs_no_scope_and_late_missing_source_stays_pending(committed_order_host, monkeypatch):
    host, order_id = committed_order_host
    app, market = host.application, host.market
    ledger = app._runtime._ledger
    order = ledger.snapshot()["orders"][order_id]
    host.clock.value = "2026-11-04T10:00:00+08:00"
    rights_before = dict(market._qualification_source_rights_issued)
    calls = []
    with monkeypatch.context() as patch:
        patch.setattr(app, "_resolve_daily_scope_order_context", lambda *_args: calls.append(True))
        pending = market.resolve_order(order)
    assert pending["kind"] == "MISSING"
    assert pending["code"] == "DAILY_OPEN_SOURCE_EVIDENCE_MISSING"
    assert calls == [] and market._qualification_source_rights_issued == rights_before
    host.clock.value = "2026-11-05T16:30:00+08:00"
    _publish_future_data_scope(host)
    before = canonical(ledger.snapshot())
    with pytest.raises(PaperMarketDataError) as missing:
        market.resolve_order(ledger.snapshot()["orders"][order_id])
    assert missing.value.code == "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
    assert canonical(ledger.snapshot()) == before
    assert market._qualification_source_rights_issued == rights_before


def test_original_application_settles_committed_daily_order_without_global_fill_ready(
    committed_order_host, monkeypatch,
):
    host, order_id = committed_order_host
    app, market = host.application, host.market
    ledger = app._runtime._ledger
    host.clock.value = "2026-11-04T16:30:00+08:00"
    _personal_daily_snapshot(host, monkeypatch, "2026-11-04")
    host.clock.value = "2026-11-05T16:30:00+08:00"
    _publish_future_data_scope(host, universe_items=("000001.SZ",))
    _controlled_catalog(monkeypatch, market)

    before = ledger.snapshot()
    assert before["orders"][order_id]["state"] in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED"}
    assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert app.spec.paper_fill_ready is False
    assert host.resources.paper_fill_ready is False
    assert app._event_resolver is market

    host.resources._runtime_qualification_owner.revoke()
    assert app.spec.paper_fill_ready is False
    assert host.resources.paper_fill_ready is False

    app._runtime.read_ledger()
    app._process_pending_fills()

    settled = ledger.snapshot()
    order = settled["orders"][order_id]
    activity = app._activity.snapshot()
    current_activity = activity.get("current") or {}
    last_activity = activity.get("last_completed") or {}
    fill_diagnostic = {
        "fill_errors": dict(app._fill_errors),
        "activity": {
            "current_operation": current_activity.get("operation"),
            "current_phase": current_activity.get("phase"),
            "last_operation": last_activity.get("operation"),
            "last_status": last_activity.get("status"),
            "last_error": last_activity.get("error"),
        },
    }
    assert order["state"] == "FILLED", fill_diagnostic
    assert order["fill_progress"]["filled_quantity"] == order["terms"]["quantity"] == 100
    assert len(order["fill_progress"]["fills"]) == 1
    assert len(settled["orders"]) == len(before["orders"]) == 1
    first_fill_lots = [
        lot for lot in settled["lots"] if lot["order_id"] == f"{order_id}:F1"
    ]
    assert len(first_fill_lots) == 1
    assert first_fill_lots[0]["quantity"] == order["fill_progress"]["filled_quantity"] == 100
    assert app.spec.paper_fill_ready is False
    assert host.resources.paper_fill_ready is False
    assert app._event_resolver is market

    from aq_next.daily_scope_exit_preparation import EXIT_BIND_COMMAND_PREFIX
    from aq_next.daily_scope_exit_selection import resolve_registered_daily_held_exit_bindings
    from aq_next.execution.coordinator import manual_daily_scope_exit_binding

    context = app._resolve_daily_scope_account_context()
    current_risk = ledger.policies[context.scope.policy.policy_id]
    assert context.scope.policy.policy_id != order["terms"]["policy_id"]
    binding_state = canonical(ledger.snapshot())
    binding_head = app._scheduler._read_verified()["head"]
    selected = resolve_registered_daily_held_exit_bindings(
        ledger=ledger, scheduler=app._scheduler,
        snapshot_store=app._runtime._snapshot_store, root_spec=app.spec,
        reading=context.reading, current_risk_policy=current_risk,
    )
    exit_binding = manual_daily_scope_exit_binding(
        selected, instrument_id="CN.SH.600000", side="SELL", close_available=False,
    )
    assert exit_binding is not None
    assert exit_binding.origin_order_ids == (order_id,)
    assert canonical(ledger.snapshot()) == binding_state
    assert app._scheduler._read_verified()["head"] == binding_head
    bind_key = EXIT_BIND_COMMAND_PREFIX + exit_binding.binding_id.removeprefix(
        "daily-held-exit-binding-"
    )
    assert ledger.command_receipt(bind_key)["status"] == "COMMITTED"
    assert app._runtime._session_store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=bind_key,
    ) is not None

    app._process_pending_fills()
    assert canonical(ledger.snapshot()) == canonical(settled)


def test_held_exit_maintenance_refreshes_after_published_scope_becomes_effective(
    committed_order_host, monkeypatch,
):
    from aq_next.daily_scope_exit_preparation import EXIT_BIND_COMMAND_PREFIX

    host, order_id = committed_order_host
    app, market = host.application, host.market
    ledger = app._runtime._ledger

    host.clock.value = "2026-11-04T16:30:00+08:00"
    _personal_daily_snapshot(host, monkeypatch, "2026-11-04")
    _controlled_catalog(monkeypatch, market)
    app._process_pending_fills()
    held = [lot for lot in ledger.snapshot()["lots"] if lot["order_id"] == order_id]
    assert len(held) == 1

    root_context = app._resolve_daily_scope_account_context()
    root_scope_id = root_context.scope.scope_id
    app._maintain_daily_scope_held_exit_bindings()
    assert app._daily_held_exit_maintenance_key[3] == root_scope_id

    # Publish through the original owner while its effective date is still in
    # the future. The current book stays on the root scope for this clock day.
    _publish_future_data_scope(host, universe_items=("000001.SZ",))
    still_root = app._resolve_daily_scope_account_context()
    assert still_root.scope.scope_id == root_scope_id
    app._maintain_daily_scope_held_exit_bindings()
    cached_key = app._daily_held_exit_maintenance_key
    cached_ledger_version = ledger.snapshot()["version"]
    assert cached_key[2] == cached_ledger_version
    assert cached_key[3] == root_scope_id

    # Cross the published scope's effective date without changing the Ledger.
    host.clock.value = "2026-11-05T16:30:00+08:00"
    current = app._resolve_daily_scope_account_context()
    assert current.scope.scope_id != root_scope_id
    assert ledger.snapshot()["version"] == cached_ledger_version
    scheduler_head = app._scheduler._read_verified()["head"]

    app._maintain_daily_scope_held_exit_bindings()
    after = ledger.snapshot()
    assert after["version"] > cached_ledger_version
    assert app._daily_held_exit_maintenance_key[3] == current.scope.scope_id
    assert app._scheduler._read_verified()["head"] == scheduler_head

    from aq_next.daily_scope_exit_selection import resolve_registered_daily_held_exit_bindings
    from aq_next.execution.coordinator import manual_daily_scope_exit_binding

    selected = resolve_registered_daily_held_exit_bindings(
        ledger=ledger, scheduler=app._scheduler,
        snapshot_store=app._runtime._snapshot_store, root_spec=app.spec,
        reading=current.reading,
        current_risk_policy=ledger.policies[current.scope.policy.policy_id],
    )
    binding = manual_daily_scope_exit_binding(
        selected, instrument_id="CN.SH.600000", side="SELL", close_available=False,
    )
    assert binding is not None
    assert binding.origin_order_ids == (order_id,)
    assert ledger.command_receipt(
        EXIT_BIND_COMMAND_PREFIX + binding.binding_id.removeprefix(
            "daily-held-exit-binding-",
        ),
    )["status"] == "COMMITTED"

    after_canonical = canonical(after)
    app._maintain_daily_scope_held_exit_bindings()
    assert canonical(ledger.snapshot()) == after_canonical
    assert app._scheduler._read_verified()["head"] == scheduler_head


def test_daily_pending_fill_gate_preserves_accepted_ledger_policy_lineage(committed_order_host):
    from dataclasses import replace
    from types import SimpleNamespace

    host, order_id = committed_order_host
    app = host.application
    ledger = app._runtime.read_ledger()
    order = ledger["orders"][order_id]
    accepted_policy_id = order["terms"]["policy_id"]
    changed_current_policy = replace(
        app.spec.policy, policy_id="controlled-current-policy-after-acceptance",
    )
    assert changed_current_policy.policy_id != accepted_policy_id

    # The order is a real accepted Ledger row. Only this helper probe models
    # the later App root selecting a different policy; the original Ledger
    # policy object, manifest, receipt, and order digest stay untouched.
    probe = SimpleNamespace(
        _spec=SimpleNamespace(
            account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
            policy=changed_current_policy,
        ),
        _runtime=SimpleNamespace(_ledger=app._runtime._ledger),
        _profile_lease=app._profile_lease,
    )
    assert type(app)._daily_pending_fill_order_is_bound(
        probe, ledger, order_id, order,
    ) is True


def test_daily_order_event_checks_model_field_purpose_before_cold_snapshot(monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace

    from aq_next import daily_scope_source
    from aq_next.data import paper_daily_source_consumer as consumer

    owner = object()
    spec = object()
    reading = SimpleNamespace(lower=datetime.fromisoformat("2026-11-05T16:30:00+08:00"))
    state = {
        "orders": {
            "accepted-order": {
                "terms": {
                    "instrument_id": "CN.SH.600000",
                    "target_date": "2026-11-04",
                },
            },
        },
    }
    runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: state))
    snapshot = object()
    calls = []

    def require_source_rights(actual_owner, *, purpose):
        assert actual_owner is owner
        calls.append(("require", purpose))

    def cold_snapshot(*_args, **_kwargs):
        calls.append(("cold_snapshot",))
        return snapshot

    monkeypatch.setattr(daily_scope_source, "require_daily_order_source_rights", require_source_rights)
    monkeypatch.setattr(
        consumer, "_context",
        lambda _owner, *, reading: (runtime, spec, state, (), reading),
    )
    monkeypatch.setattr(consumer, "_cold_snapshot", cold_snapshot)
    monkeypatch.setattr(consumer, "resolve_daily_order_facts", lambda **_kwargs: None)
    monkeypatch.setattr(consumer, "_current_rights", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(consumer, "daily_source_static_binding", lambda *_args, **_kwargs: {})

    result = consumer._daily_order_event_in_scope(
        owner, state, "accepted-order", reading,
    )

    assert result is None
    assert calls == [("require", "MODEL_QUALIFICATION"), ("cold_snapshot",)]


def test_committed_order_rights_keep_selected_identity_and_reject_misbinding(
    committed_order_host, monkeypatch,
):
    from aq_next import daily_scope_source as scope
    from aq_next.data import paper_daily_source_consumer as consumer
    from aq_next.data.paper_daily_source_consumer import DAILY_FACTS_PURPOSE
    from aq_next.daily_scope_source import DailyScopeSourceViewError

    host, order_id = committed_order_host
    app, market = host.application, host.market
    host.clock.value = "2026-11-04T16:30:00+08:00"
    _personal_daily_snapshot(host, monkeypatch, "2026-11-04")
    _controlled_catalog(monkeypatch, market)

    ledger_before = canonical(app._runtime._ledger.snapshot())
    scheduler_head_before = app._scheduler._read_verified()["head"]
    with daily_scope_order_source_view(
        owner=market, resources=host.resources, application=app, order_id=order_id,
    ) as view:
        current_binding = scope._daily_read_source_rights_binding_from_view(
            market, view, purpose=DAILY_FACTS_PURPOSE,
        )
        capability = market.issue_qualification_source_rights(
            resources=current_binding["resources"],
            application=current_binding["application"],
            profile_lease=current_binding["profile_lease"],
            execution_policy=current_binding["execution_policy"],
            configuration_digest=current_binding["configuration_digest"],
            resource_binding_digest=current_binding["resource_binding_digest"],
            qualified_scope_digest=current_binding["qualified_scope_digest"],
            symbols=current_binding["symbols"], purpose=DAILY_FACTS_PURPOSE,
        )
        assert capability is not None
        instrument_ids = tuple(sorted(
            f"CN.{exchange}.{code}"
            for code, exchange in (symbol.split(".") for symbol in view.read_symbols)
        ))
        assert consumer._current_rights(
            market, view.spec, instrument_ids,
        ) is capability

        mismatches = (
            ("resources", object()),
            ("application", object()),
            ("profile_lease", object()),
            ("execution_policy", object()),
            ("configuration_digest", "0" * 64),
            ("resource_binding_digest", "1" * 64),
            ("qualified_scope_digest", "2" * 64),
        )
        for field, replacement in mismatches:
            def mismatched_binding(_owner, selected_view, *, purpose):
                assert selected_view is view and purpose == DAILY_FACTS_PURPOSE
                result = dict(current_binding)
                result[field] = replacement
                return result

            with monkeypatch.context() as patch:
                patch.setattr(
                    scope, "_daily_read_source_rights_binding_from_view",
                    mismatched_binding,
                )
                with pytest.raises(
                    PaperMarketDataError,
                    match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
                ):
                    consumer._current_rights(market, view.spec, instrument_ids)

        original_binding = scope._daily_read_source_rights_binding_from_view

        def changed_selection(_owner, selected_view, *, purpose):
            entry = scope._SELECTIONS.entry
            scope._SELECTIONS.entry = (market, object())
            try:
                return original_binding(_owner, selected_view, purpose=purpose)
            finally:
                scope._SELECTIONS.entry = entry

        with monkeypatch.context() as patch:
            patch.setattr(
                scope, "_daily_read_source_rights_binding_from_view",
                changed_selection,
            )
            with pytest.raises(DailyScopeSourceViewError) as rejected:
                consumer._current_rights(market, view.spec, instrument_ids)
        assert rejected.value.code == "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"

    assert canonical(app._runtime._ledger.snapshot()) == ledger_before
    assert app._scheduler._read_verified()["head"] == scheduler_head_before
