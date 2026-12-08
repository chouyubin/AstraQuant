"""Original manual SELL lifecycle after a same-profile Bootstrap/App reopen."""

import re

import pytest
from hashlib import sha256

from aq_next.persistence.ledger import canonical
from test_daily_scope_order_source import (
    _personal_daily_snapshot,
    _confirm_request,
    _controlled_catalog,
    _paper_preview_request,
    committed_order_personal_case,
    committed_order_host,
)
from test_personal_manual_order import (
    _manual_config_real_bootstrap_calendar,
    _persist_controlled_manual_scheduler_round,
    _rebind_personal_source_rights_inputs,
)


def _financial_trade_state(state):
    return {
        key: state[key]
        for key in ("cash", "available_cash", "lots", "realized_pnl", "orders")
    }


def _manual_ledger_receipt_key(command_key):
    return "manual-" + sha256(command_key.encode("utf-8")).hexdigest()


def _read_manual_ledger_command_receipt(ledger, command_key, *, expected=None):
    """Check the current book version separately from immutable command data."""
    receipt = ledger.command_receipt(_manual_ledger_receipt_key(command_key))
    assert receipt is not None
    assert receipt["ledger_version"] == ledger.snapshot()["version"]
    immutable_fields = (
        "status", "key", "action", "request_digest", "request", "result",
    )
    command = {field: receipt[field] for field in immutable_fields}
    if expected is not None:
        assert canonical(command) == canonical({
            field: expected[field] for field in immutable_fields
        })
    return receipt


def _continue_manual_sell_lifecycle(
    host, buy_order_id, buy_session_receipt, buy_command_receipt, monkeypatch,
):
    app, market = host.application, host.market
    runtime = app._runtime
    ledger = runtime._ledger

    assert canonical(runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key="controlled-old-order-accept",
    )) == canonical(buy_session_receipt)
    _read_manual_ledger_command_receipt(
        ledger, "controlled-old-order-accept", expected=buy_command_receipt,
    )

    # The original daily acquisition and consumer settle the accepted order
    # from a controlled AKShare capture. Ledger derives T+1 from its calendar.
    # The next trading day's original Scheduler round is the risk-admission
    # owner. Its 16:00 slot is due only inside the 60-second lateness window;
    # 16:30 remains inside the same round until the 17:00 freeze.
    host.clock.value = "2026-11-04T16:00:02+08:00"
    sell_round_key = _persist_controlled_manual_scheduler_round(host.personal_case)
    assert app._scheduler.current_round_key(runtime._ledger.clock()) == sell_round_key
    host.scheduler_round_key = sell_round_key

    host.clock.value = "2026-11-04T16:30:00+08:00"
    source_snapshot = _personal_daily_snapshot(host, monkeypatch, "2026-11-04")
    assert source_snapshot is not None
    _controlled_catalog(monkeypatch, market)
    app._process_pending_fills()

    settled = ledger.snapshot()
    buy_order = settled["orders"][buy_order_id]
    assert buy_order["state"] == "FILLED"
    assert buy_order["fill_progress"]["filled_quantity"] == 100
    assert len(buy_order["fill_progress"]["fills"]) == 1
    assert len(settled["orders"]) == 1 and set(settled["orders"]) == {buy_order_id}
    buy_lot_id = f"{buy_order_id}:F1"
    buy_lots = [lot for lot in settled["lots"] if lot["order_id"] == buy_lot_id]
    assert len(buy_lots) == 1
    buy_lot = buy_lots[0]
    assert buy_lot["quantity"] == 100
    assert buy_lot["sellable_date"] == "2026-11-05"
    assert canonical(runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key="controlled-old-order-accept",
    )) == canonical(buy_session_receipt)
    _read_manual_ledger_command_receipt(
        ledger, "controlled-old-order-accept", expected=buy_command_receipt,
    )

    command_key = "controlled-personal-manual-sell-t-plus-one"
    sell_request = _paper_preview_request(
        app, command_key, "SUBMIT", instrument_id="CN.SH.600000",
        side="SELL", quantity=100, limit_price="10.00",
    )
    before_preview = canonical(ledger.snapshot())
    preview = app.preview_manual_order(request=sell_request)
    assert preview["status"] == "PREVIEW_READY", preview
    sell_terms = preview["proposed_terms"]
    assert sell_terms["side"] == "SELL"
    assert sell_terms["quantity"] == 100
    assert sell_terms["target_date"] == buy_lot["sellable_date"]
    assert canonical(ledger.snapshot()) == before_preview

    confirmation_request = _confirm_request(preview, command_key)
    confirmation_diagnostics = []
    coordinator = app._runtime._coordinator._coordinator
    original_manual_preview_error = coordinator._manual_preview_error
    original_manual_confirm_refusal = coordinator._manual_confirm_refusal

    def record_confirmation_diagnostic(stage, code):
        if (
            len(confirmation_diagnostics) < 8
            and type(code) is str
            and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code)
        ):
            confirmation_diagnostics.append({"stage": stage, "code": code})

    def observe_manual_preview_error(
        operation, code, *, account_id=None, ledger_version=None,
    ):
        record_confirmation_diagnostic("_manual_preview_error", code)
        return original_manual_preview_error(
            operation, code, account_id=account_id, ledger_version=ledger_version,
        )

    def observe_manual_confirm_refusal(
        preview, status, code, *, account_id=None, ledger_version=None,
    ):
        record_confirmation_diagnostic("_manual_confirm_refusal", code)
        return original_manual_confirm_refusal(
            preview, status, code, account_id=account_id, ledger_version=ledger_version,
        )

    with monkeypatch.context() as confirmation_observer:
        confirmation_observer.setattr(
            coordinator, "_manual_preview_error", observe_manual_preview_error,
        )
        confirmation_observer.setattr(
            coordinator, "_manual_confirm_refusal", observe_manual_confirm_refusal,
        )
        accepted_sell = app.confirm_manual_order_preview(request=confirmation_request)
    accepted_sell_plain = dict(accepted_sell)
    if accepted_sell_plain.get("status") != "ACCEPTED":
        print(
            "MANUAL_SELL_CONFIRM_DIAGNOSTICS "
            + repr(confirmation_diagnostics[:8])
        )
    assert accepted_sell_plain["status"] == "ACCEPTED", {
        "accepted_sell": accepted_sell_plain,
        "coordinator_diagnostics": confirmation_diagnostics,
    }
    sell_receipt = accepted_sell["operation_receipt"]
    sell_order_id = sell_receipt["order_id"]

    after_accept = ledger.snapshot()
    sell_order = after_accept["orders"][sell_order_id]
    assert sell_order["state"] == "ACCEPTED"
    assert sell_order["terms"]["side"] == "SELL"
    assert sell_order["terms"]["target_date"] == buy_lot["sellable_date"]
    assert len(after_accept["orders"]) == 2
    assert set(after_accept["orders"]) == {buy_order_id, sell_order_id}
    assert sum(
        order["terms"]["side"] == "SELL"
        for order in after_accept["orders"].values()
    ) == 1
    assert after_accept["lots"] == settled["lots"]
    assert after_accept["cash"] == settled["cash"]
    assert runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    ) is not None
    sell_session_receipt = runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    )
    sell_command_receipt = _read_manual_ledger_command_receipt(ledger, command_key)
    _read_manual_ledger_command_receipt(
        ledger, "controlled-old-order-accept", expected=buy_command_receipt,
    )

    after_accept_canonical = canonical(after_accept)
    replay = app.confirm_manual_order_preview(request=confirmation_request)
    assert replay["status"] == "ACCEPTED"
    assert replay["operation_receipt"] == sell_receipt
    assert canonical(ledger.snapshot()) == after_accept_canonical
    assert canonical(runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    )) == canonical(sell_session_receipt)
    _read_manual_ledger_command_receipt(
        ledger, command_key, expected=sell_command_receipt,
    )
    _read_manual_ledger_command_receipt(
        ledger, "controlled-old-order-accept", expected=buy_command_receipt,
    )

    # Settle the accepted T+1 SELL from the next complete, controlled daily bar
    # through the same original acquisition and fill owners.
    from decimal import Decimal

    host.clock.value = "2026-11-05T16:30:00+08:00"
    sell_source_snapshot = _personal_daily_snapshot(
        host, monkeypatch, "2026-11-05",
    )
    assert sell_source_snapshot is not None
    before_sell_fill = ledger.snapshot()
    sell_before = before_sell_fill["orders"][sell_order_id]
    assert sell_before["state"] == "ACCEPTED"
    assert sell_before["fill_progress"]["fills"] == []

    app._process_pending_fills()

    after_sell_fill = ledger.snapshot()
    assert len(after_sell_fill["orders"]) == 2
    buy_after_sell = after_sell_fill["orders"][buy_order_id]
    sell_after_fill = after_sell_fill["orders"][sell_order_id]
    assert buy_after_sell["state"] == "FILLED"
    assert sell_after_fill["state"] == "FILLED"
    assert sell_after_fill["fill_progress"]["filled_quantity"] == 100
    assert sell_after_fill["fill_progress"]["remaining_quantity"] == 0
    sell_fills = sell_after_fill["fill_progress"]["fills"]
    assert len(sell_fills) == 1
    sell_fill = sell_fills[0]
    assert sell_fill["quantity"] == 100

    buy_fills = buy_after_sell["fill_progress"]["fills"]
    assert len(buy_fills) == 1
    buy_fill = buy_fills[0]

    def amount(value):
        return Decimal(str(value))

    def fee_lines_total(fill):
        return sum(
            (amount(value) for value in fill["fee_lines"].values()),
            Decimal("0"),
        )

    assert fee_lines_total(buy_fill) == amount(buy_fill["fees"])
    assert fee_lines_total(sell_fill) == amount(sell_fill["fees"])
    assert amount(buy_lot["cost"]) == amount(buy_fill["gross"]) + amount(buy_fill["fees"])
    assert amount(sell_fill["cost_basis"]) == amount(buy_lot["cost"])
    assert amount(after_sell_fill["cash"]) - amount(before_sell_fill["cash"]) == (
        amount(sell_fill["gross"]) - amount(sell_fill["fees"])
    )
    assert amount(after_sell_fill["realized_pnl"]) - amount(
        before_sell_fill["realized_pnl"]
    ) == (
        amount(sell_fill["gross"])
        - amount(sell_fill["fees"])
        - amount(sell_fill["cost_basis"])
    )

    closed_buy_lots = [
        lot for lot in after_sell_fill["lots"] if lot["order_id"] == buy_lot_id
    ]
    assert len(closed_buy_lots) == 1
    assert closed_buy_lots[0]["quantity"] == 0
    assert amount(closed_buy_lots[0]["cost"]) == Decimal("0")
    assert canonical(runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key="controlled-old-order-accept",
    )) == canonical(buy_session_receipt)
    _read_manual_ledger_command_receipt(
        ledger, "controlled-old-order-accept", expected=buy_command_receipt,
    )
    assert canonical(runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key=command_key,
    )) == canonical(sell_session_receipt)
    _read_manual_ledger_command_receipt(
        ledger, command_key, expected=sell_command_receipt,
    )

    settled_financial_trade_state = _financial_trade_state(after_sell_fill)
    app._process_pending_fills()
    app._maintain_daily_scope_held_exit_bindings()
    assert _financial_trade_state(ledger.snapshot()) == settled_financial_trade_state



@pytest.fixture
def _sell_calendar_has_known_tail(_manual_config_real_bootstrap_calendar, monkeypatch):
    """Keep one trading day after the controlled SELL settlement day."""
    import test_daily_account_config
    from aq_next.paper_profile import calendar_binding_digest

    current = test_daily_account_config.request

    def request_with_known_tail(*args, **kwargs):
        configuration = current(*args, **kwargs)
        days = tuple(configuration["schedule"]["trading_days"])
        if "2026-11-06" not in days:
            days = days + ("2026-11-06",)
        configuration["schedule"]["trading_days"] = list(days)
        configuration["calendar_digest"] = calendar_binding_digest(
            configuration["calendar_id"], days,
        )
        return configuration

    monkeypatch.setattr(test_daily_account_config, "request", request_with_known_tail)


def test_original_manual_sell_is_t_plus_one_and_confirmation_replays_once(
    _sell_calendar_has_known_tail, committed_order_host, monkeypatch,
):
    host, buy_order_id = committed_order_host
    case = host.personal_case
    previous_bootstrap = host.bootstrap
    previous_app = host.application
    previous_resources = host.resources
    previous_market = host.market
    previous_runtime = previous_app._runtime
    previous_ledger = previous_runtime._ledger
    previous_calendar_owner = previous_bootstrap._config6_calendar_producer
    previous_directory_owner = getattr(
        previous_calendar_owner, "_config6_directory_provider", None,
    )
    assert previous_calendar_owner is not None and previous_directory_owner is not None
    assert callable(previous_bootstrap._catalog_provider_factory)
    assert previous_bootstrap._profile_lease is case.lease
    case.lease.assert_owner()

    buy_order = previous_ledger.snapshot()["orders"][buy_order_id]
    assert buy_order["state"] == "ACCEPTED"
    assert buy_order["terms"]["side"] == "BUY"
    assert buy_order["terms"]["target_date"] == "2026-11-04"
    buy_session_receipt = previous_runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key="controlled-old-order-accept",
    )
    buy_command_receipt = _read_manual_ledger_command_receipt(
        previous_ledger, "controlled-old-order-accept",
    )
    assert buy_session_receipt is not None and buy_command_receipt is not None
    before_reopen = previous_ledger.snapshot()
    before_reopen_trade_state = _financial_trade_state(before_reopen)
    profile = previous_bootstrap._profile_dir
    lease = case.lease
    catalog_provider_factory = previous_bootstrap._catalog_provider_factory
    resource_factory = previous_bootstrap._resource_factory

    # Close only the Bootstrap/App owner. Keep its exact Lease alive so the
    # fresh Bootstrap is the sole owner of this same isolated profile.
    previous_bootstrap.close()
    lease.assert_owner()
    from aq_next.paper_bootstrap import create_bootstrap_application

    reopened_bootstrap = create_bootstrap_application(
        profile, lease,
        resource_factory=resource_factory,
        catalog_provider_factory=catalog_provider_factory,
    )
    try:
        reopened_bootstrap.open_paper_application(
            command_key="controlled-personal-manual-sell-reopen-open",
        )
        reopened_bootstrap.bind_execution_policy(
            command_key="controlled-personal-manual-sell-reopen-bind",
        )
        app = reopened_bootstrap.paper_application
        resources = reopened_bootstrap._paper_resources
        assert app is not None and resources is not None
        runtime = app._runtime
        market = resources.snapshot_resolver.__self__
        assert app is not previous_app
        assert runtime is not previous_runtime
        assert resources is not previous_resources
        assert market is not previous_market

        from aq_next.data.trading_calendar import TradingCalendarProducer

        reopened_calendar_owner = reopened_bootstrap._config6_calendar_producer
        assert type(reopened_calendar_owner) is TradingCalendarProducer
        assert reopened_calendar_owner is not previous_calendar_owner
        assert reopened_calendar_owner._profile_lease is lease
        assert reopened_calendar_owner._config6_directory_provider is not previous_directory_owner

        case.bootstrap = reopened_bootstrap
        case.app = app
        case.resources = resources
        case.market = market
        host.clock.bind(resources.ledger_clock)
        case.clock = resources.ledger_clock
        scope = _rebind_personal_source_rights_inputs(case)
        host.bootstrap = reopened_bootstrap
        host.application = app
        host.resources = resources
        host.market = market
        host.scope = scope
        host.lease = lease

        assert app._scheduler.current_round_key(resources.ledger_clock()) == host.scheduler_round_key
        reopened_bootstrap.control_paper_application(
            command_key="controlled-personal-manual-sell-reopen-resume",
            action="RESUME",
        )
        owner = resources._issued_runtime_qualification_owner()
        assert app._assert_manual_order_admission() is owner
        host.manual_owner = owner

        after_reopen = runtime._ledger.snapshot()
        assert _financial_trade_state(after_reopen) == before_reopen_trade_state
        assert set(after_reopen["orders"]) == {buy_order_id}
        assert canonical(runtime._session_store.load_control_receipt(
            action="MANUAL_ORDER", control_key="controlled-old-order-accept",
        )) == canonical(buy_session_receipt)
        _read_manual_ledger_command_receipt(
            runtime._ledger, "controlled-old-order-accept", expected=buy_command_receipt,
        )

        _continue_manual_sell_lifecycle(
            host, buy_order_id, buy_session_receipt, buy_command_receipt, monkeypatch,
        )
    finally:
        reopened_bootstrap.close()
