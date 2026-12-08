"""CONFIG/7 action lifecycle through one original App and its durable owners.

The model, daily source transport and business date are controlled test inputs.
The five-role runner, scheduled Jobs, permits, acceptance, Ledger fills and
receipts remain the original product owners; this is not real-Qwen evidence.
"""

from datetime import date, datetime
from decimal import Decimal
import json
import socket
import time
from types import SimpleNamespace

import pytest

from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.ledger import canonical
from test_personal_research_source import _issue, personal_source


MATRIX_INITIAL_AT = "2026-11-03T15:00:00+08:00"
SYMBOLS = ("600000.SH", "000001.SZ", "688000.SH", "920992.BJ")
INSTRUMENTS = tuple(
    "CN." + symbol.split(".")[1] + "." + symbol.split(".")[0]
    for symbol in SYMBOLS
)
ORDERED_INSTRUMENTS = INSTRUMENTS[:3]


@pytest.fixture(autouse=True)
def _deny_network(monkeypatch, request):
    from test_personal_research_task_permit import _install_original_clock_sampling

    sample_source = _install_original_clock_sampling(monkeypatch, initial_at=MATRIX_INITIAL_AT)
    options = dict(request.node.callspec.params["personal_source"])
    options["initial_at"] = MATRIX_INITIAL_AT
    options["clock_sample_source"] = sample_source
    strategy_version = options.get("strategy_version")
    if strategy_version == "market-paper@1":
        import test_four_board_listing_age_codec as listing_fixture

        original_row = listing_fixture._row

        def single_symbol_listing(code, suffix, board):
            return original_row("002023" if code == "000001" else code, suffix, board)

        monkeypatch.setattr(listing_fixture, "_row", single_symbol_listing)
    request.node.callspec.params["personal_source"] = options

    def denied(*_args, **_kwargs):
        raise AssertionError("CONFIG/7 action matrix must not access a real network")

    monkeypatch.setattr(socket.socket, "connect", denied)
    monkeypatch.setattr(socket.socket, "sendto", denied)
    monkeypatch.setattr(socket, "create_connection", denied)

    # Build a legal isolated CONFIG/7 risk bundle at the approved five-lot
    # limit and use the same bounded role route as the original task fixture.
    import test_daily_account_config as config_fixture
    import test_personal_research_source as source_fixture
    import aq_next.paper_application as app_module
    from aq_next.providers.team_model_config import default_team_model_config
    from aq_next.research.team_capacity import build_config4_team_role_routes

    original_policy_builder = source_fixture.paper_default_daily_policy_from_config
    approved_add = options.get("approved_add")
    approved_rules = []
    max_position_lots = 3 if approved_add else 5

    def matrix_policy(**configuration):
        configuration["max_position_lots"] = max_position_lots
        policy = original_policy_builder(**configuration)
        if approved_rules:
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

            policy = paper_default_policy_from_manifest({
                **json.loads(canonical(policy.manifest())), "automatic_add_rules": approved_rules,
            })
        return policy

    monkeypatch.setattr(
        source_fixture, "paper_default_daily_policy_from_config", matrix_policy,
    )
    monkeypatch.setattr(
        config_fixture, "paper_default_daily_policy_from_config", matrix_policy,
    )
    original_request = config_fixture.request

    def matrix_request(*args, **kwargs):
        payload = original_request(*args, **kwargs)
        payload["max_position_lots"] = max_position_lots
        if strategy_version is not None:
            payload["strategy_version"] = strategy_version
        schedule = dict(payload["schedule"])
        schedule["trading_days"] = (
            *schedule["trading_days"], "2026-11-06",
        )
        # ScheduleManifest.body() serializes both tuple fields as lists.
        schedule["trading_days"] = tuple(schedule["trading_days"])
        schedule["run_times"] = tuple(schedule["run_times"])
        # Revalidate the settlement-only day with the original schedule owner;
        # this adds no scheduler task and leaves the three task dates intact.
        payload["schedule"] = config_fixture.ScheduleManifest(**schedule).body()
        payload["calendar_digest"] = config_fixture.calendar_binding_digest(
            payload["calendar_id"], tuple(payload["schedule"]["trading_days"]),
        )
        if approved_add:
            from aq_next.paper_scheduler import PaperScheduler

            # The shared source fixture binds its account to this official calendar.
            scheduled = config_fixture.ScheduleManifest(**{**schedule, "calendar_id": "CN-EXCHANGE-SSE"})
            slot = datetime.fromisoformat("2026-11-04T16:00:00+08:00")
            approved_rules.append({
                "account_id": payload["model_account_id"],
                "instrument_id": "002023.SZ",
                "strategy_id": strategy_version,
                "task_id": PaperScheduler._task_key(scheduled, slot),
                "reason": "PLANNED_TRANCHE",
                "target_date": "2026-11-05",
                "target_weight_bps": 420,
                "eligible_from": "2026-11-04T15:34:00+08:00",
            })
        return payload

    monkeypatch.setattr(config_fixture, "request", matrix_request)

    original_binding = source_fixture._controlled_model_binding

    def bounded_model_binding(*args, **kwargs):
        from dataclasses import asdict

        _route, capability = original_binding(*args, **kwargs)
        routes = build_config4_team_role_routes(
            asdict(capability.config), default_team_model_config(),
            max_input_bytes=200_000, max_output_tokens=128,
            timeout_seconds=120, max_response_bytes=64_000,
            unknown_observed_at="2026-11-03T00:00:00+08:00",
        )
        return routes[0]["primary"], capability

    monkeypatch.setattr(
        source_fixture, "_controlled_model_binding", bounded_model_binding,
    )

    original_open = app_module.open_assembled_paper_application

    def explicit_scheduler_open(**kwargs):
        return original_open(**{**kwargs, "auto_tick": False})

    monkeypatch.setattr(
        app_module, "open_assembled_paper_application", explicit_scheduler_open,
    )


def _advance_original_clock(case, target):
    if type(target) is str:
        target = datetime.fromisoformat(target)
    clock = case.resources.ledger_clock
    current = clock()
    if current.lower >= target:
        return current
    if current.upper >= target:
        raise AssertionError(("original clock uncertainty overlaps target", current, target))
    if case.clock_sample_source is None:
        raise AssertionError("original controlled clock sample source is unavailable")
    reading = case.clock_sample_source.advance_to(clock, target)
    assert reading.lower >= target, (reading, target)
    return reading


def _acquire_daily_snapshot(case, monkeypatch, *, trade_day, capture_at, raw_open="10", market_only=False):
    """Issue original source rights and acquisition receipt for a controlled bar."""
    from aq_next.data import analysis_akshare_worker as worker
    from aq_next.data import baostock_observed_financials as baostock
    from aq_next.data.akshare_free_market_data import (
        AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID,
    )
    from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
    from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
    from aq_next.data.snapshot_model_input import _canonical
    from aq_next.data.snapshot_source_evidence import (
        SourceResponseCapture, _capture_metadata, _project_ak_response,
    )
    from test_baostock_observed_financials import _body

    purposes = ("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION")
    if not market_only:
        listing = case.resources._prepare_personal_listing_observation(
            application=case.app,
            profile_lease=case.lease,
            assert_current=case.resources.personal_research_policy_assert_current,
            assert_wait_current=case.lease.assert_owner,
        )
        assert listing["status"] == "OBSERVED", listing
        purposes += ("DAILY_FINANCIAL_INPUT", "DAILY_LISTING_FACTS")
    for purpose in purposes:
        changes = {}
        if purpose == "DAILY_FINANCIAL_INPUT":
            changes["symbols"] = tuple(
                symbol for symbol in case.scope.symbols if symbol.endswith((".SH", ".SZ"))
            )
        _issue(case, purpose=purpose, **changes)

    capture_started = False
    selected_symbols = tuple(case.app.spec.symbols)

    def daily(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        nonlocal capture_started
        proxy = worker._AttemptRequests(None, dict(
            symbols=symbols, begin=begin, end=end, adjusted=adjusted,
            upstream_policy=upstream_policy, timeout_seconds=5,
        ))
        rows = []
        for symbol in symbols:
            assert symbol in selected_symbols
            assert begin <= trade_day <= end, (begin, trade_day, end)
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            identity = proxy._identity(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
                {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"},
            )
            if not capture_started:
                _advance_original_clock(case, capture_at)
                capture_started = True
            with attempt_guard(identity) as check:
                check()
                reading = case.resources.ledger_clock()
                assert reading.lower >= capture_at, (reading, capture_at)
                body = {"data": {ticker: {"qfqday" if adjusted else "day": [[
                    trade_day, "10" if adjusted else raw_open, "10", "10",
                    "10" if adjusted else raw_open, "2500", "unused", "0.29", "2.53",
                ]]}}}
                capture = SourceResponseCapture(
                    AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID, "TENCENT",
                    "CN." + exchange + "." + code,
                    "RESEARCH_ADJUSTED" if adjusted else "RAW",
                    ("kline_dayqfq2026=" if adjusted else "kline_day2026=")
                    .encode() + json.dumps(body).encode(),
                    reading.lower.isoformat(), reading.upper.isoformat(),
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
                    provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID,
                    upstream="TENCENT", raw_row_sha256=canonical_row_sha256(raw),
                    amount_cny=Decimal(str(raw["amount"])),
                    turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                    source_row_json=_canonical(raw), source_response=capture,
                ))
                check.validate_result()
        return tuple(rows)

    def financial(request, *, deadline, before_send):
        before_send()
        value = _body(code=request["code"], statDate="2026-09-30", pubDate="2026-10-25")
        value["request"] = dict(request)
        return baostock._encode(value)

    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", daily)
    monkeypatch.setattr(baostock, "_fetch_guarded", financial)
    return acquire_daily_snapshot_from_runtime(
        case.market,
        SimpleNamespace(task_key=f"CONFIG7-ACTION-SOURCE:{trade_day}"),
        symbols=selected_symbols,
        include_financials=not market_only,
        include_listing_facts=not market_only,
    )


def _controlled_model_transport(task_plans, calls, *, instruments=INSTRUMENTS):
    from test_research_team_v2_five_roles import _messages_binding, _response
    from test_team_role_router import _Response

    task_ordinals = {}

    def opener(request, *, timeout):
        body = json.loads(request.data)
        messages = body["messages"]
        binding = _messages_binding(messages)
        task_id = binding["task_id"]
        ordinal = task_ordinals.setdefault(task_id, len(task_ordinals))
        role = binding["role_id"]
        calls.append((task_id, role))
        if role != "synthesizer":
            content = _response(role, messages, None)
        else:
            plan = task_plans[ordinal]
            evidence = json.loads(messages[1]["content"].split("\nEvidence:\n", 1)[1])
            evidence_for = {
                row["instrument_id"]: row["evidence_ref"]
                for row in evidence["entries"]
            }
            counter_for = {
                row["instrument_id"]: row["index"]
                for row in binding["prior"]["counter_items"]
            }
            assert tuple(binding["instruments"]) == instruments
            content = json.dumps({
                "task_id": binding["task_id"],
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": [{
                    "instrument_id": instrument_id,
                    "action": plan[instrument_id][0],
                    "rationale": "controlled action-path input",
                    "evidence_refs": [evidence_for[instrument_id]],
                    "counter_evidence_refs": [counter_for[instrument_id]],
                    "invalidation_conditions": ["new evidence"],
                    "target_weight_bps": plan[instrument_id][1],
                } for instrument_id in binding["instruments"]],
            })
        return _Response({
            "model": body["model"],
            "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 64, "completion_tokens": 16},
        }, request.full_url)

    return opener, task_ordinals


def _tick_original_app(case, at):
    reading = _advance_original_clock(case, at)
    assert reading.lower == at and reading.upper == at
    return case.app.tick(BoundedClock(
        reading.lower, reading.upper, reading.origin, trusted=True,
    ))


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "acquisition": True,
    "official_listing": True,
    "initial_at": MATRIX_INITIAL_AT,
    "symbols": list(SYMBOLS),
}], indirect=True)
def test_config7_original_producer_buy_then_add_hold_reduce_exit(
    personal_source, monkeypatch,
):
    """Two fresh original scheduled tasks cover five intents without real Qwen."""
    from test_daily_scope_order_source import _controlled_catalog
    import test_free_four_board_directory as directory
    from aq_next.execution.lot_rules import board_lot_for

    started_at = time.monotonic()

    def phase(name, status):
        print(
            f"[CONFIG7_ACTION_MATRIX] {name} elapsed={time.monotonic() - started_at:.3f}s status={status}",
            flush=True,
        )

    case = personal_source
    app, resources = case.app, case.resources
    case.clock = resources.ledger_clock
    initial_clock = case.clock.commit_reading()
    first_day_listing_at = datetime.fromisoformat("2026-11-03T15:34:00+08:00")
    original_slot_start = datetime.fromisoformat("2026-11-03T16:00:00+08:00")
    assert initial_clock.upper <= first_day_listing_at < original_slot_start, initial_clock
    assert case.clock_sample_source is not None
    assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert set(app.spec.symbols) == set(SYMBOLS)
    assert app.spec.calendar_days == (
        "2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06",
    )
    assert app.spec.schedule.trading_days == app.spec.calendar_days
    assert app.spec.schedule.run_times == ("16:00:00",)
    assert app.spec.schedule.max_lateness_seconds == 60
    assert app._scheduler_thread is None
    assert all(
        app.spec.policy.rule_for_instrument(instrument_id).max_position
        == board_lot_for(instrument_id).min_quantity * 5
        for instrument_id in INSTRUMENTS
    )

    app.control("task-execution-enable", "RESUME")

    initial_plan = {
        INSTRUMENTS[0]: ("BUY", 200),
        INSTRUMENTS[1]: ("BUY", 200),
        INSTRUMENTS[2]: ("BUY", 200),
        INSTRUMENTS[3]: ("HOLD", 200),
    }
    action_matrix = {
        INSTRUMENTS[0]: ("ADD", 320),
        INSTRUMENTS[1]: ("REDUCE", 100),
        INSTRUMENTS[2]: ("EXIT", 0),
        INSTRUMENTS[3]: ("HOLD", 200),
    }
    calls = []
    opener, task_ordinals = _controlled_model_transport(
        (initial_plan, action_matrix), calls,
    )
    clients = tuple(set(resources.research_team_runner_factory._route_clients.values()))
    assert clients
    for client in clients:
        monkeypatch.setattr(client, "_opener", opener)
    phase("preparation_complete", "ready")

    def acquire_day(day):
        from aq_next.data.free_market_data import daily_bar_available_at

        directory_at = datetime.fromisoformat(f"{day}T15:34:00+08:00")
        daily_at = datetime.fromisoformat(f"{day}T15:36:00+08:00")
        tick_at = datetime.fromisoformat(f"{day}T16:00:02+08:00")
        assert directory_at <= daily_at < tick_at
        assert daily_at >= daily_bar_available_at(date.fromisoformat(day))
        _advance_original_clock(case, directory_at)
        monkeypatch.setattr(
            directory, "NOW", directory_at,
        )
        snapshot = _acquire_daily_snapshot(case, monkeypatch, trade_day=day, capture_at=daily_at)
        assert snapshot.knowledge_cutoff >= daily_at
        assert all(
            row.available_at <= snapshot.knowledge_cutoff
            for row in (*snapshot.raw_prices, *snapshot.research_prices)
        )
        assert set(SYMBOLS).issubset({item.symbol for item in snapshot.instruments})
        return snapshot

    ledger = app._runtime._ledger
    acquire_day("2026-11-03")
    _controlled_catalog(monkeypatch, case.market)
    first_tick_at = datetime.fromisoformat("2026-11-03T16:00:02+08:00")
    assert original_slot_start <= first_tick_at < datetime.fromisoformat("2026-11-03T16:01:00+08:00")
    phase("first_tick_start", "running")
    first = _tick_original_app(case, first_tick_at)
    phase("first_tick_end", first.get("status", "unknown"))
    assert first["status"] == "SUCCEEDED", first
    first_outcome = first["outcome"]
    assert first_outcome["automatic_acceptance"] == "COMPLETED", first_outcome
    first_rows = {row["instrument_id"]: row for row in first_outcome["automatic_acceptances"]}
    first_order_ids = {}
    for instrument_id in INSTRUMENTS:
        row = first_rows[instrument_id]
        action = initial_plan[instrument_id][0]
        assert row["action"] == action
        if action == "HOLD":
            assert row["receipt"]["state"] == "HOLD", row
            assert "order_id" not in row["receipt"]
            continue
        assert row["receipt"]["state"] == "ACCEPTED", row
        order_id = row["receipt"]["order_id"]
        first_order_ids[instrument_id] = order_id
        order = ledger.snapshot()["orders"][order_id]
        assert order["terms"]["side"] == "BUY"
        assert order["terms"]["target_date"] == "2026-11-04"
        assert order["terms"]["quantity"] == 200

    first_task_key = first["task_key"]
    assert app._scheduler.status()["last_task"]["task_key"] == first_task_key
    first_run_id = first_outcome["team_run_id"]
    first_run = app._runtime._team_record_store.get_run(first_run_id)
    assert first_run["task_id"] == first_task_key
    assert first_run["status"] == "COMPLETED"
    assert set(first_order_ids) == set(ORDERED_INSTRUMENTS)

    acquire_day("2026-11-04")
    app._process_pending_fills()
    first_fills = ledger.snapshot()
    # Independent fixture arithmetic: bars are CNY 10; the bound schedule
    # charges max(CNY 5, gross * 0.0003), gross * 0.00001, and sell gross *
    # 0.0005, with each fee line rounded up to cents.
    initial_cash = Decimal(first_fills["initial_cash"])
    assert initial_cash == Decimal("100000.00")
    assert Decimal(first_fills["cash"]) == initial_cash - Decimal("6015.06")
    assert first_fills["realized_pnl"] == "0.00"
    first_filled_count = sum(
        first_fills["orders"][order_id]["state"] == "FILLED"
        for order_id in first_order_ids.values()
    )
    phase("first_fills", f"filled={first_filled_count}/{len(first_order_ids)}")
    first_lot_ids = {}
    for instrument_id, order_id in first_order_ids.items():
        order = first_fills["orders"][order_id]
        assert order["state"] == "FILLED"
        assert order["fill_progress"]["filled_quantity"] == 200
        assert len(order["fill_progress"]["fills"]) == 1
        fill = order["fill_progress"]["fills"][0]
        assert fill["gross"] == "2000.00"
        assert fill["fees"] == "5.02"
        assert fill["fee_lines"] == {"commission": "5.00", "transfer_fee": "0.02"}
        assert fill["cost_basis"] == "0.00"
        lots = [
            lot for lot in first_fills["lots"]
            if lot["instrument_id"] == instrument_id and lot["quantity"] > 0
        ]
        assert len(lots) == 1
        assert sum(lot["quantity"] for lot in lots) == 200
        assert all(lot["sellable_date"] == "2026-11-05" for lot in lots)
        assert lots[0]["cost"] == "2005.02"
        first_lot_ids[instrument_id] = lots[0]["order_id"]

    before_action_task = canonical(ledger.snapshot())
    phase("second_tick_start", "running")
    second_tick_at = datetime.fromisoformat("2026-11-04T16:00:02+08:00")
    assert datetime.fromisoformat("2026-11-04T16:00:00+08:00") <= second_tick_at
    assert second_tick_at < datetime.fromisoformat("2026-11-04T16:01:00+08:00")
    second = _tick_original_app(case, second_tick_at)
    phase("second_tick_end", second.get("status", "unknown"))
    assert second["status"] == "SUCCEEDED", second
    second_outcome = second["outcome"]
    assert second_outcome["automatic_acceptance"] == "COMPLETED", second_outcome
    second_rows = {row["instrument_id"]: row for row in second_outcome["automatic_acceptances"]}
    second_order_ids = {}
    expected = {
        "ADD": (INSTRUMENTS[0], "BUY", 100),
        "REDUCE": (INSTRUMENTS[1], "SELL", 100),
        "EXIT": (INSTRUMENTS[2], "SELL", 200),
    }
    for instrument_id, (action, _target_weight) in action_matrix.items():
        row = second_rows[instrument_id]
        assert row["action"] == action
        if action == "HOLD":
            assert row["status"] == "HOLD"
            assert row["receipt"]["state"] == "HOLD"
            assert "order_id" not in row["receipt"]
            continue
        assert row["receipt"]["state"] == "ACCEPTED", row
        order_id = row["receipt"]["order_id"]
        second_order_ids[action] = order_id
        order = ledger.snapshot()["orders"][order_id]
        assert order["terms"]["side"] == expected[action][1]
        assert order["terms"]["instrument_id"] == expected[action][0]
        assert order["terms"]["quantity"] == expected[action][2]
        assert order["terms"]["target_date"] == "2026-11-05"

    hold_lots_before_fill = [
        lot for lot in ledger.snapshot()["lots"]
        if lot["instrument_id"] == INSTRUMENTS[3] and lot["quantity"] > 0
    ]
    assert not hold_lots_before_fill
    assert canonical(ledger.snapshot()) != before_action_task
    second_task_key = second["task_key"]
    assert second_task_key != first_task_key
    assert app._scheduler.status()["last_task"]["task_key"] == second_task_key
    second_run_id = second_outcome["team_run_id"]
    assert second_run_id != first_run_id
    second_run = app._runtime._team_record_store.get_run(second_run_id)
    assert second_run["task_id"] == second_task_key
    assert second_run["status"] == "COMPLETED"
    assert task_ordinals == {first_task_key: 0, second_task_key: 1}

    acquire_day("2026-11-05")
    pre_settlement = ledger.snapshot()
    assert pre_settlement["cash"] == first_fills["cash"]
    assert pre_settlement["realized_pnl"] == "0.00"
    seller_source_lot_ids = set()
    for action in ("REDUCE", "EXIT"):
        instrument_id, _side, quantity = expected[action]
        sell_order = pre_settlement["orders"][second_order_ids[action]]
        allocations = sell_order["lot_allocations"]
        assert allocations == [{
            "lot_id": first_lot_ids[instrument_id], "quantity": quantity,
        }]
        seller_source_lot_ids.update(item["lot_id"] for item in allocations)
    app._process_pending_fills()
    settled = ledger.snapshot()
    final_filled_count = sum(
        settled["orders"][order_id]["state"] == "FILLED"
        for order_id in second_order_ids.values()
    )
    phase("final_fills", f"filled={final_filled_count}/{len(second_order_ids)}")
    for action, order_id in second_order_ids.items():
        order = settled["orders"][order_id]
        assert order["state"] == "FILLED"
        assert order["fill_progress"]["filled_quantity"] == expected[action][2]
        assert len(order["fill_progress"]["fills"]) == 1
        fill = order["fill_progress"]["fills"][0]
        expected_fill = {
            "ADD": (
                "1000.00", "5.01",
                {"commission": "5.00", "transfer_fee": "0.01"}, "0.00",
            ),
            "REDUCE": (
                "1000.00", "5.51",
                {"commission": "5.00", "transfer_fee": "0.01", "stamp_duty": "0.50"},
                "1002.51",
            ),
            "EXIT": (
                "2000.00", "6.02",
                {"commission": "5.00", "transfer_fee": "0.02", "stamp_duty": "1.00"},
                "2005.02",
            ),
        }[action]
        assert (fill["gross"], fill["fees"], fill["fee_lines"], fill["cost_basis"]) == expected_fill

    expected_final_cash = (
        initial_cash - Decimal("6015.06") - Decimal("1005.01")
        + Decimal("994.49") + Decimal("1993.98")
    )
    assert expected_final_cash == Decimal("95968.40")
    assert Decimal(settled["cash"]) == expected_final_cash
    expected_realized_pnl = (
        Decimal("1000.00") - Decimal("5.51") - Decimal("1002.51")
        + Decimal("2000.00") - Decimal("6.02") - Decimal("2005.02")
    )
    assert expected_realized_pnl == Decimal("-19.06")
    assert Decimal(settled["realized_pnl"]) == expected_realized_pnl

    reduced_original_lot = next(
        lot for lot in settled["lots"]
        if lot["order_id"] == first_lot_ids[INSTRUMENTS[1]]
    )
    exited_original_lot = next(
        lot for lot in settled["lots"]
        if lot["order_id"] == first_lot_ids[INSTRUMENTS[2]]
    )
    assert (reduced_original_lot["quantity"], reduced_original_lot["cost"]) == (100, "1002.51")
    assert (exited_original_lot["quantity"], exited_original_lot["cost"]) == (0, "0.00")
    added_lots = [
        lot for lot in settled["lots"]
        if lot["instrument_id"] == INSTRUMENTS[0] and lot["quantity"] > 0
    ]
    assert sum(lot["quantity"] for lot in added_lots) == 300
    assert sum(
        lot["quantity"] for lot in added_lots
        if lot["sellable_date"] == "2026-11-06"
    ) == 100
    add_lot = next(
        lot for lot in added_lots
        if lot["order_id"] == second_order_ids["ADD"] + ":F1"
    )
    assert (add_lot["quantity"], add_lot["cost"], add_lot["sellable_date"]) == (
        100, "1005.01", "2026-11-06",
    )
    assert add_lot["order_id"] not in seller_source_lot_ids
    quantities = {
        instrument_id: sum(
            lot["quantity"] for lot in settled["lots"]
            if lot["instrument_id"] == instrument_id
        )
        for instrument_id in INSTRUMENTS
    }
    assert quantities == {
        INSTRUMENTS[0]: 300,
        INSTRUMENTS[1]: 100,
        INSTRUMENTS[2]: 0,
        INSTRUMENTS[3]: 0,
    }
    settled_state = canonical(settled)
    app._process_pending_fills()
    assert canonical(ledger.snapshot()) == settled_state
    assert len(calls) == 2 * (4 * 4 + 1)


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "acquisition": True,
    "official_listing": True,
    "symbols": ["002023.SZ"],
    "strategy_version": "market-paper@1",
}], indirect=True)
@pytest.mark.parametrize("automatic_exit", [False, True], ids=["buy", "exit"])
def test_market_paper_scheduled_buy_settles_once_at_next_raw_open(
    personal_source, monkeypatch, automatic_exit,
):
    """Controlled source, clock and role responses through the original Paper host."""
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from test_daily_scope_order_source import _controlled_catalog
    from test_paper_runtime_qualification import _controlled_consumer_publication
    from test_personal_team_run import _park_start_workers
    import test_free_four_board_directory as directory

    case = personal_source
    app = case.app
    instrument = "CN.SZ.002023"
    assert app.spec.strategy_version == "market-paper@1"
    assert app.spec.symbols == ("002023.SZ",)
    ledger = app._runtime._ledger
    before = ledger.snapshot()
    assert before["cash"] == "100000.00" and not before["orders"] and not before["lots"]

    # Test-only audited catalog for this exact original owner. No production
    # supplier rights or role outputs are used by this regression.
    _controlled_catalog(monkeypatch, case.market)
    calls = []
    task_plans = [{instrument: ("BUY", 200)}]
    if automatic_exit:
        task_plans.append({instrument: ("EXIT", 0)})
    opener, task_ordinals = _controlled_model_transport(task_plans, calls, instruments=(instrument,))
    for client in set(case.resources.research_team_runner_factory._route_clients.values()):
        monkeypatch.setattr(client, "_opener", opener)

    _park_start_workers(monkeypatch)
    bench = bootstrap_workbench_for(case.bootstrap)
    started = bench.execute("start_paper_application", {"command_key": "market-paper-controlled-start"})
    assert started["status"] == "STARTED", started
    assert app._scheduler.status()["plan_state"] == "ACTIVE"

    def acquire_day(day, *, raw_open="10"):
        directory_at = datetime.fromisoformat(f"{day}T15:34:00+08:00")
        capture_at = datetime.fromisoformat(f"{day}T15:36:00+08:00")
        _advance_original_clock(case, capture_at)
        monkeypatch.setattr(directory, "NOW", directory_at)
        return _acquire_daily_snapshot(
            case, monkeypatch, trade_day=day, capture_at=capture_at,
            raw_open=raw_open,
        )

    first_snapshot = acquire_day("2026-11-03")
    assert first_snapshot.research_eligible, [(issue.code, issue.path) for issue in first_snapshot.issues]
    assert app._runtime_qualified_capability is None
    # Use the existing controlled publisher for the exact original runtime
    # owner. The scheduler, research, order gate and ledger stay real.
    _controlled_consumer_publication(
        (case.lease.profile_root, case.lease, case.bootstrap, None, case.resources, None, None),
        monkeypatch,
    )
    at = datetime.fromisoformat("2026-11-03T16:00:02+08:00")
    reading = _advance_original_clock(case, at)
    assert at <= reading.lower <= reading.upper < datetime.fromisoformat("2026-11-03T16:01:00+08:00")
    result = app.tick(BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True))
    assert result["status"] == "SUCCEEDED", (
        result, calls, {key: order["state"] for key, order in ledger.snapshot()["orders"].items()},
    )
    assert {role for _, role in calls} == {"market_analyst", "counter_reviewer", "synthesizer"}
    assert task_ordinals == {result["task_key"]: 0}
    outcome = result["outcome"]
    row, = outcome["automatic_acceptances"]
    assert row["action"] == "BUY" and row["receipt"]["state"] == "ACCEPTED", row
    order_id = row["receipt"]["order_id"]
    accepted = ledger.snapshot()
    order = accepted["orders"][order_id]
    assert order["terms"]["timing_policy_id"] == "NEXT_TRADING_DAY_DAILY_OPEN@1"
    assert order["terms"]["target_date"] == "2026-11-04"
    assert order["terms"]["quantity"] == 200
    assert not accepted["lots"]

    target_snapshot = acquire_day("2026-11-04", raw_open="9.80")
    raw = target_snapshot.raw_bar(instrument, date(2026, 11, 4))
    assert (raw.open, raw.close) == (Decimal("9.80"), Decimal("10"))
    # A normal later worker tick can see the archived target-day receipt only
    # once its conservative received-at upper bound has passed.
    now = _advance_original_clock(case, datetime.fromisoformat("2026-11-04T15:37:00+08:00"))
    assert now.lower >= target_snapshot.knowledge_cutoff
    app._process_pending_fills()

    filled = ledger.snapshot()
    assert set(filled["orders"]) == {order_id}
    order = filled["orders"][order_id]
    assert order["state"] == "FILLED", (app._fill_errors, app._evidence_backoff.snapshot())
    fill, = order["fill_progress"]["fills"]
    assert fill["price"] == "9.80" and fill["gross"] == "1960.00" and fill["fees"] == "5.02"
    projection = app._risk_components["event_projection"]
    projection.catch_up()
    events = projection.stream.query(filters={"event_type": "FILL_RECORDED"})
    confirmed, = events["events"]
    assert confirmed["payload"]["order_key"] == order_id
    fill_id = confirmed["references"]["fill_id"]
    lot, = filled["lots"]
    assert (lot["quantity"], lot["cost"], lot["sellable_date"]) == (200, "1965.02", "2026-11-05")
    assert filled["cash"] == "98034.98"

    exit_receipt = None
    if automatic_exit:
        at = datetime.fromisoformat("2026-11-04T16:00:02+08:00")
        reading = _advance_original_clock(case, at)
        exit_result = app.tick(BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True))
        assert exit_result["status"] == "SUCCEEDED", exit_result
        exit_task = exit_result["task_key"]
        assert task_ordinals == {result["task_key"]: 0, exit_task: 1}
        assert {role for task, role in calls if task == exit_task} == {
            "market_analyst", "counter_reviewer", "synthesizer",
        }
        exit_row, = exit_result["outcome"]["automatic_acceptances"]
        assert exit_row["action"] == "EXIT" and exit_row["receipt"]["state"] == "ACCEPTED", exit_row
        exit_order_id = exit_row["receipt"]["order_id"]
        pending = ledger.snapshot()
        assert set(pending["orders"]) == {order_id, exit_order_id}
        sell_order = pending["orders"][exit_order_id]
        terms = sell_order["terms"]
        assert (terms["side"], terms["quantity"], terms["timing_policy_id"]) == (
            "SELL", 200, "NEXT_TRADING_DAY_DAILY_OPEN@1",
        )
        assert terms["target_date"] == lot["sellable_date"] == "2026-11-05"
        assert sell_order["lot_allocations"] == [{"lot_id": lot["order_id"], "quantity": 200}]
        assert not sell_order["fill_progress"]["fills"]
        assert pending["cash"] == filled["cash"] and pending["lots"] == filled["lots"]

        exit_snapshot = acquire_day("2026-11-05", raw_open="9.99")
        exit_bar = exit_snapshot.raw_bar(instrument, date(2026, 11, 5))
        assert (exit_bar.open, exit_bar.close) == (Decimal("9.99"), Decimal("10"))
        now = _advance_original_clock(case, datetime.fromisoformat("2026-11-05T15:37:00+08:00"))
        assert now.lower >= exit_snapshot.knowledge_cutoff
        app._process_pending_fills()

        settled = ledger.snapshot()
        assert set(settled["orders"]) == {order_id, exit_order_id}
        sell_order = settled["orders"][exit_order_id]
        assert sell_order["state"] == "FILLED", (app._fill_errors, app._evidence_backoff.snapshot())
        exit_fill, = sell_order["fill_progress"]["fills"]
        assert (exit_fill["price"], exit_fill["gross"], exit_fill["fees"], exit_fill["cost_basis"]) == (
            "9.99", "1998.00", "6.02", "1965.02",
        )
        assert (settled["cash"], settled["realized_pnl"]) == ("100026.96", "26.96")
        assert sum(lot["quantity"] for lot in settled["lots"]) == 0
        projection.catch_up()
        events = projection.stream.query(filters={"event_type": "FILL_RECORDED"})["events"]
        assert len(events) == 2
        exit_event, = (event for event in events if event["payload"]["order_key"] == exit_order_id)
        exit_receipt = {
            "task_key": exit_task, "order_id": exit_order_id,
            "fill_id": exit_event["references"]["fill_id"], "raw_open": str(exit_bar.open),
            "target_date": terms["target_date"], "cash": settled["cash"], "quantity": 0,
            "realized_pnl": settled["realized_pnl"],
        }

    bench.execute("pause", {"command_key": "market-paper-controlled-pause"})
    expected = ledger.snapshot()

    profile = case.lease.profile_root
    case.bootstrap.close()
    case.lease.close()
    with ProfileLease.acquire(profile) as reopened_lease:
        reopened = create_bootstrap_application(profile, reopened_lease)
        try:
            reopened.open_paper_application(command_key="market-paper-controlled-reopen")
            cold_app = reopened.paper_application
            cold_app._process_pending_fills()
            assert cold_app._runtime.read_ledger() == expected
        finally:
            reopened.close()

    print("CONTROLLED_MARKET_PAPER_D1=" + json.dumps({
        "task_key": result["task_key"], "order_id": order_id, "fill_id": fill_id,
        "instrument_id": instrument, "raw_open": str(raw.open), "cash": filled["cash"],
        "quantity": lot["quantity"], "sellable_date": lot["sellable_date"],
        "cold_reopen_unchanged": True,
    }, sort_keys=True), flush=True)
    if exit_receipt is not None:
        print("CONTROLLED_MARKET_PAPER_D1_EXIT=" + json.dumps({
            **exit_receipt, "cold_reopen_unchanged": True,
        }, sort_keys=True), flush=True)


@pytest.fixture
def controlled_daily_sdk_import(monkeypatch):
    import importlib.metadata
    import sys
    from types import SimpleNamespace

    from aq_next.data.akshare_free_market_data import AKSHARE_VERSION

    # Controlled worker responses supply the data without importing an optional SDK.
    installed_version = importlib.metadata.version
    monkeypatch.setattr(
        importlib.metadata, "version",
        lambda name: AKSHARE_VERSION if name == "akshare" else installed_version(name),
    )
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace())


@pytest.mark.usefixtures("controlled_daily_sdk_import")
@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "acquisition": True,
    "official_listing": True,
    "symbols": ["600000.SH", "002023.SZ"],
    "strategy_version": "market-paper@1",
    "approved_add": True,
}], indirect=True)
def test_market_paper_scheduled_add_and_reduce_settle_at_next_raw_open(personal_source, monkeypatch):
    """Controlled team decisions on the original account, scheduler and ledger."""
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.research.account_review import AccountReviewService
    from test_daily_scope_order_source import _controlled_catalog
    from test_paper_runtime_qualification import _controlled_consumer_publication
    from test_personal_team_run import _park_start_workers
    import test_free_four_board_directory as directory

    case = personal_source
    app = case.app
    ledger = app._runtime._ledger
    reduce_symbol, add_symbol = instruments = ("CN.SH.600000", "CN.SZ.002023")
    assert app.spec.strategy_version == "market-paper@1"
    rule, = app.spec.policy.manifest()["automatic_add_rules"]
    assert rule["strategy_id"] == app.spec.strategy_version
    assert rule["account_id"] == app.spec.account_id
    _controlled_catalog(monkeypatch, case.market)
    calls = []
    opener, task_ordinals = _controlled_model_transport(
        ({symbol: ("BUY", 200) for symbol in instruments},
         {reduce_symbol: ("REDUCE", 90), add_symbol: ("ADD", 420)}),
        calls, instruments=instruments,
    )
    for client in set(case.resources.research_team_runner_factory._route_clients.values()):
        monkeypatch.setattr(client, "_opener", opener)

    _park_start_workers(monkeypatch)
    bench = bootstrap_workbench_for(case.bootstrap)
    started = bench.execute("start_paper_application", {"command_key": "controlled-rebalance-start"})
    assert started["status"] == "STARTED", started

    def acquire_day(day, raw_open="10"):
        capture_at = datetime.fromisoformat(f"{day}T15:36:00+08:00")
        _advance_original_clock(case, capture_at)
        monkeypatch.setattr(directory, "NOW", datetime.fromisoformat(f"{day}T15:34:00+08:00"))
        snapshot = _acquire_daily_snapshot(
            case, monkeypatch, trade_day=day, capture_at=capture_at, raw_open=raw_open,
        )
        now = _advance_original_clock(case, datetime.fromisoformat(f"{day}T15:37:00+08:00"))
        assert now.lower >= snapshot.knowledge_cutoff
        return snapshot

    def tick(day, *, trusted=True):
        reading = _advance_original_clock(case, datetime.fromisoformat(f"{day}T16:00:02+08:00"))
        return app.tick(BoundedClock(reading.lower, reading.upper, reading.origin, trusted=trusted))

    acquire_day("2026-11-03")
    _controlled_consumer_publication(
        (case.lease.profile_root, case.lease, case.bootstrap, None, case.resources, None, None),
        monkeypatch,
    )
    opened = tick("2026-11-03")
    assert opened["status"] == "SUCCEEDED", opened
    opening_orders = {
        row["instrument_id"]: row["receipt"]["order_id"]
        for row in opened["outcome"]["automatic_acceptances"]
        if row["receipt"]["state"] == "ACCEPTED"
    }
    assert set(opening_orders) == set(instruments), opened
    acquire_day("2026-11-04", raw_open="9.80")
    for _ in opening_orders:
        app._process_pending_fills()
    before = ledger.snapshot()
    assert before["cash"] == "96069.96"
    assert {lot["instrument_id"]: lot["quantity"] for lot in before["lots"]} == {
        symbol: 200 for symbol in instruments
    }
    print("CONTROLLED_REBALANCE opening positions settled", flush=True)

    rebalanced = tick("2026-11-04")
    assert rebalanced["status"] == "SUCCEEDED", rebalanced
    assert rebalanced["task_key"] == rule["task_id"]
    assert task_ordinals == {opened["task_key"]: 0, rebalanced["task_key"]: 1}
    assert {role for task, role in calls if task == rebalanced["task_key"]} == {
        "market_analyst", "counter_reviewer", "synthesizer",
    }
    accepted = {row["action"]: row["receipt"] for row in rebalanced["outcome"]["automatic_acceptances"]}
    assert set(accepted) == {"ADD", "REDUCE"}, rebalanced
    assert all(receipt["state"] == "ACCEPTED" for receipt in accepted.values()), accepted
    order_ids = {action: receipt["order_id"] for action, receipt in accepted.items()}
    pending = ledger.snapshot()
    assert set(pending["orders"]) == set(opening_orders.values()) | set(order_ids.values())
    assert pending["cash"] == before["cash"] and pending["lots"] == before["lots"]
    add = pending["orders"][order_ids["ADD"]]
    reduce = pending["orders"][order_ids["REDUCE"]]
    assert len({add["terms"]["instrument_id"], reduce["terms"]["instrument_id"]}) == 2
    for order, side, symbol in ((add, "BUY", add_symbol), (reduce, "SELL", reduce_symbol)):
        terms = order["terms"]
        assert (terms["side"], terms["instrument_id"], terms["quantity"]) == (side, symbol, 100)
        assert (terms["timing_policy_id"], terms["target_date"]) == (
            "NEXT_TRADING_DAY_DAILY_OPEN@1", "2026-11-05",
        )
    assert add["reserved_cash"] == "1010.02"
    assert pending["available_cash"] == "95059.94"
    assert reduce["reserved_cash"] == "0.00"
    original_sell_lot = next(lot for lot in before["lots"] if lot["instrument_id"] == reduce_symbol)
    assert original_sell_lot["sellable_date"] == "2026-11-05"
    assert reduce["lot_allocations"] == [{"lot_id": original_sell_lot["order_id"], "quantity": 100}]
    print("CONTROLLED_REBALANCE accepted", order_ids, flush=True)

    snapshot = acquire_day("2026-11-05", raw_open="9.99")
    for symbol in instruments:
        raw = snapshot.raw_bar(symbol, date(2026, 11, 5))
        assert (raw.open, raw.close) == (Decimal("9.99"), Decimal("10"))
    for _ in order_ids:
        app._process_pending_fills()
    settled = ledger.snapshot()
    assert set(settled["orders"]) == set(pending["orders"])
    expected_fees = {"ADD": ("5.01", "0.00"), "REDUCE": ("5.51", "982.51")}
    for action, order_id in order_ids.items():
        order = settled["orders"][order_id]
        assert order["state"] == "FILLED", (app._fill_errors, app._evidence_backoff.snapshot())
        assert order["reserved_cash"] == "0.00"
        fill, = order["fill_progress"]["fills"]
        assert (fill["price"], fill["gross"], fill["fees"], fill["cost_basis"]) == (
            "9.99", "999.00", *expected_fees[action],
        )
    assert (settled["cash"], settled["available_cash"], settled["realized_pnl"]) == (
        "96059.44", "96059.44", "10.98",
    )
    assert {symbol: sum(lot["quantity"] for lot in settled["lots"] if lot["instrument_id"] == symbol)
            for symbol in instruments} == {add_symbol: 300, reduce_symbol: 100}

    review = AccountReviewService(
        case.lease.profile_root, case.lease, account_id=app.spec.account_id, ledger=ledger,
    )
    report = review._collect("2026-11-05", datetime.fromisoformat("2026-11-05T15:37:04+08:00"))
    trading = report["sections"]["orders_and_fills"]
    assert {fill["order_id"] for fill in trading["fills"]} == set(order_ids.values())
    assert trading["fill_count"] == 2
    assert trading["fees"]["value"] == "10.52"
    assert trading["daily_realized_pnl"]["value"] == settled["realized_pnl"]
    assert ledger.snapshot() == settled

    projection = app._risk_components["event_projection"]
    projection.catch_up()
    events = projection.stream.query(filters={"event_type": "FILL_RECORDED"})["events"]
    assert len(events) == 4
    fill_ids = {event["payload"]["order_key"]: event["references"]["fill_id"] for event in events}
    assert set(fill_ids) == set(settled["orders"])

    bench.execute("pause", {"command_key": "controlled-rebalance-pause"})
    paused = ledger.snapshot()
    paused_result = tick("2026-11-05")
    assert paused_result["task_key"] is None, paused_result
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    assert len(calls) == 6 and ledger.snapshot() == paused

    profile = case.lease.profile_root
    case.bootstrap.close()
    case.lease.close()
    with ProfileLease.acquire(profile) as reopened_lease:
        reopened = create_bootstrap_application(profile, reopened_lease)
        try:
            reopened.open_paper_application(command_key="controlled-rebalance-reopen")
            cold = reopened.paper_application
            cold._process_pending_fills()
            assert cold._runtime.read_ledger() == paused
        finally:
            reopened.close()
    print("CONTROLLED_REBALANCE_D1=" + json.dumps({
        "task": rebalanced["task_key"],
        "orders": {action: {"order_id": order_id, "fill_id": fill_ids[order_id]}
                   for action, order_id in order_ids.items()},
        "raw_open": "9.99", "cash": settled["cash"], "realized_pnl": settled["realized_pnl"],
        "cold_reopen_unchanged": True, "paused_without_new_work": True,
        "daily_review_fills": trading["fill_count"], "daily_review_fees": trading["fees"]["value"],
    }, sort_keys=True), flush=True)


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "acquisition": True,
    "official_listing": True,
    "symbols": ["002023.SZ"],
    "strategy_version": "market-paper@1",
}], indirect=True)
def test_paused_market_paper_formally_qualifies_only_its_bound_roles(personal_source, monkeypatch):
    """The Workbench probe uses the issued daily snapshot and the real receipt validator."""
    from copy import deepcopy
    from types import MappingProxyType

    from aq_next.data import baostock_observed_financials, paper_market_data
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.research.team_binding import MARKET_PAPER_ROLES, MARKET_PAPER_STRATEGY
    from test_daily_scope_order_source import _controlled_catalog
    import test_free_four_board_directory as directory

    case = personal_source
    app = case.app
    assert app.spec.strategy_version == MARKET_PAPER_STRATEGY
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "market-qualification-pause"})
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    before = app._runtime.read_ledger()
    _controlled_catalog(monkeypatch, case.market)

    calls = []
    instrument = "CN.SZ.002023"
    opener, _ = _controlled_model_transport(
        ({instrument: ("HOLD", 0)},), calls, instruments=(instrument,),
    )
    for client in set(case.resources.research_team_runner_factory._route_clients.values()):
        monkeypatch.setattr(client, "_opener", opener)

    day = "2026-11-03"
    monkeypatch.setattr(directory, "NOW", datetime.fromisoformat(f"{day}T15:34:00+08:00"))
    capture_at = datetime.fromisoformat(f"{day}T15:36:00+08:00")
    _advance_original_clock(case, capture_at)
    _acquire_daily_snapshot(case, monkeypatch, trade_day=day, capture_at=capture_at)
    _advance_original_clock(case, datetime.fromisoformat(f"{day}T16:00:00+08:00"))

    with monkeypatch.context() as missing:
        missing.setattr(paper_market_data, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({}))
        rejected = bench.execute("qualify_model_inference", {"command_key": "market-source-missing"})
        assert rejected["state"] == "NOT_READY", rejected
        assert rejected["reason_codes"][0] == "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY", rejected
        assert rejected["attempted_role_ids"] == [] and calls == []

    def reject_financial_request(*_args, **_kwargs):
        pytest.fail("market-paper qualification fetched an unused financial input")

    monkeypatch.setattr(baostock_observed_financials, "_fetch_guarded", reject_financial_request)
    payload = {"command_key": "market-qualify-controlled"}
    qualified = bench.execute("qualify_model_inference", payload)
    assert qualified["state"] == "QUALIFIED", (qualified["reason_codes"], qualified["attempted_role_ids"], calls)
    assert tuple(qualified["attempted_role_ids"]) == MARKET_PAPER_ROLES
    assert tuple(role for _, role in calls) == MARKET_PAPER_ROLES
    assert all(task_id == qualified["task_id"] for task_id, _ in calls)

    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    receipt = lifecycle._receipt_for_current_scope()
    assert receipt.news_capability is None and receipt.news_source_rights is None
    assert receipt.pit_source_rights.purpose == "MODEL_QUALIFICATION"
    assert receipt.daily_source_rights.purpose == "DAILY_PAPER_FACTS"
    assert bench.execute("qualify_model_inference", payload) == qualified
    store = case.resources.research_team_record_store
    original_requests = store.list_requests

    def wrong_role(run_id):
        requests = deepcopy(original_requests(run_id))
        requests[0]["request"]["role_id"] = "fundamental_analyst"
        return requests

    monkeypatch.setattr(store, "list_requests", wrong_role)
    rejected = bench.execute("qualify_model_inference", payload)
    assert rejected["state"] == "UNKNOWN", rejected
    assert tuple(role for _, role in calls) == MARKET_PAPER_ROLES
    assert app._runtime_qualified_capability is None
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    assert app._runtime.read_ledger() == before


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "official_listing": True,
    "symbols": [f"60000{digit}.SH" for digit in range(9)],
    "strategy_version": "market-paper@1",
}], indirect=True)
def test_market_qualification_probe_keeps_eight_authorized_holdings(personal_source, monkeypatch):
    from aq_next.data import paper_daily_acquisition, paper_daily_source_consumer
    from aq_next.data.paper_market_data import PaperMarketDataError
    from aq_next.data.snapshots import SourceOrigin
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from test_runtime_chain import _snapshot_bytes

    case = personal_source
    app = case.app
    runtime = app._runtime
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "market-eight-holdings-pause"})
    before = runtime.read_ledger()
    scope = case.resources.model_qualification_probe_scope(
        application=app, profile_lease=case.lease, execution_policy=app.spec.policy,
    )
    held_symbols = tuple(sorted(set(scope.symbols) - {scope.probe_symbol}))
    assert len(held_symbols) == 8
    holdings = ["CN.SH." + symbol.split(".")[0] for symbol in held_symbols]

    # These are controlled inputs to the selection boundary. Keep the actual
    # Workbench route and scoped-symbol validator, and stop before inference.
    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    monkeypatch.setattr(lifecycle, "_preflight", lambda *_args, **_kwargs: ())
    monkeypatch.setattr(paper_daily_source_consumer, "_held_valuation_instruments", lambda _state: tuple(holdings))
    snapshot = runtime.import_snapshot(
        _snapshot_bytes(), cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
        synthetic=False, source_origin=SourceOrigin.OBSERVED_FREE,
    )
    requests = []
    probes = []

    def acquire(owner, _task, *, symbols, **_kwargs):
        requests.append(symbols)
        owner._validate_scoped_symbols(symbols)
        return snapshot

    def inspect_probe(_snapshot, *, symbols, **_kwargs):
        probes.append(symbols)
        raise PaperMarketDataError("CONTROLLED_PROBE_SCOPE_VERIFIED")

    monkeypatch.setattr(paper_daily_acquisition, "acquire_daily_snapshot_from_runtime", acquire)
    monkeypatch.setattr(runtime, "prepare_qualification_probe_inputs", inspect_probe)
    report = bench.execute("qualify_model_inference", {"command_key": "market-eight-holdings"})
    assert report["reason_codes"] == ["CONTROLLED_PROBE_SCOPE_VERIFIED"], report
    assert requests == [held_symbols]
    assert probes == [(held_symbols[0],)]
    assert report["attempted_role_ids"] == []

    holdings[:] = ["CN.SH.600099"]
    report = bench.execute("qualify_model_inference", {"command_key": "market-holdings-outside-scope"})
    assert report["reason_codes"] == ["PAPER_DAILY_SOURCE_SCOPE_INVALID"], report
    assert report["attempted_role_ids"] == []
    assert requests == [held_symbols]
    assert runtime.read_ledger() == before



@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "acquisition": True,
    "official_listing": True,
    "symbols": ["000001.SZ"],
}], indirect=True)
def test_after_close_review_runs_on_trading_days_and_preserves_archive(personal_source, monkeypatch):
    import importlib.metadata
    import sys
    from aq_next.data.akshare_free_market_data import AKSHARE_VERSION
    from aq_next.paper_background_host import BackgroundHostPreferences
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.persistence.display_preferences import DisplayPreferences
    from aq_next.data import public_stock_news
    from test_account_review_model import _Response
    from test_account_review_schedule import _Clock, _ExecutionAdapter, _NotificationAdapter, _RegistryAdapter, _launch_command, _wait_for
    import test_free_four_board_directory as directory

    case = personal_source
    app = case.app
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "close-review-test-pause"})
    assert app._scheduler.status()["plan_state"] == "PAUSED"
    assert not app.spec.model_ready
    assert app._runtime_qualified_capability is None
    assert app._runtime.read_ledger()["orders"] == {}
    finance = app._runtime.read_ledger()
    DisplayPreferences(case.lease).save({"watchlist_symbol": "000001.SZ", "watchlist_present": True})
    # Only the optional SDK import is substituted. The original authenticated
    # source owns publication and reads the controlled worker response.
    original_version = importlib.metadata.version
    monkeypatch.setattr(importlib.metadata, "version",
                        lambda name: AKSHARE_VERSION if name == "akshare" else original_version(name))
    monkeypatch.setitem(sys.modules, "akshare", SimpleNamespace())

    days = ("2026-11-03", "2026-11-04")
    clock = _Clock(datetime.fromisoformat(f"{days[0]}T15:55:00+08:00"))
    from aq_next.research.account_review import AccountReviewService

    monkeypatch.setattr(AccountReviewService, "_now", lambda self: clock())
    calls = []

    def news(payload, *, profile_root, profile_lease, close_admission):
        assert profile_root == case.lease.profile_root and profile_lease is case.lease
        assert payload == {"symbols": ["000001.SZ"], "days": 1}
        day = clock().date().isoformat()
        calls.append(day)
        return {
            "schema_id": "AQN-PUBLIC-STOCK-NEWS/1", "symbols": payload["symbols"],
            "status": "PARTIAL" if day == days[0] else "UNAVAILABLE",
            "model_input_authorized": False, "execution_authorized": False,
            "sources": [{
                "symbol": "000001.SZ", "search_provider": "EASTMONEY_MEDIA",
                "status": "OBSERVED" if day == days[0] else "UNAVAILABLE", "reason_code": None,
            }, {
                "symbol": "000001.SZ", "search_provider": "CNINFO",
                "status": "UNAVAILABLE", "reason_code": "CONTROLLED_SOURCE_MISSING",
            }],
            "items": [{
                "symbol": "000001.SZ", "instrument_id": "CN.SZ.000001",
                "evidence_id": "controlled-news-1", "kind": "MEDIA",
                "title": "Controlled citation not authorized for model input",
                "source_url": "https://example.com/report", "source_host": "example.com",
                "reported_publisher": "Controlled source", "publication_date": day,
                "publication_date_status": "INDEX_REPORTED", "relevance": "TITLE_MATCH",
            }] if day == days[0] else [],
        }

    monkeypatch.setattr(public_stock_news, "observe_profile_stock_news", news)
    observed_model = []

    def controlled_completion(request, *, timeout):
        model_payload = json.loads(request.data)
        facts = json.loads(model_payload["messages"][-1]["content"])
        observed_model.append(facts)
        assert "Controlled citation" not in json.dumps(facts)
        response = _Response({
            "choices": [{"message": {"content": "Review of the admitted daily facts."}}],
            "usage": {"completion_tokens": 10},
        })
        response.geturl = lambda: request.full_url
        return response

    client = app.strategy_model_client
    assert client is not None
    monkeypatch.setattr(client, "_opener", controlled_completion)

    def host():
        return BackgroundHostPreferences(
            case.bootstrap, _launch_command(case.lease.profile_root),
            execution_adapter=_ExecutionAdapter(), registry_adapter=_RegistryAdapter(),
            notification_adapter=_NotificationAdapter(), poll_interval_seconds=30,
            account_review_clock=clock,
        )

    def reports():
        return bench.execute("account_review_list", {"limit": 10, "cursor": None})["reports"]

    active = host()
    # Use the actual background review driver without also starting the OS
    # notification or backup workers in this finance-isolated contract.
    active._start_account_review_schedule()
    try:
        assert reports() == []
        old_ids = set()
        for index, day in enumerate(days):
            monkeypatch.setattr(directory, "NOW", datetime.fromisoformat(f"{day}T15:34:00+08:00"))
            capture_at = datetime.fromisoformat(f"{day}T15:56:00+08:00")
            _advance_original_clock(case, capture_at)
            snapshot = _acquire_daily_snapshot(
                case, monkeypatch, trade_day=day, capture_at=capture_at, market_only=True,
            )
            close = datetime.fromisoformat(f"{day}T16:00:00+08:00")
            _advance_original_clock(case, close)
            from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition

            validate_daily_snapshot_acquisition(case.market, snapshot, instrument_ids=("CN.SZ.000001",))
            clock.set(close)
            active._review_schedule.tick()
            try:
                status = _wait_for(lambda: (
                    state if (state := active._review_schedule.status()).get("last_success")
                    and state["last_success"]["date"] == day and not state["in_flight"] else None
                ), timeout=80)
            except AssertionError:
                raise AssertionError(active._review_schedule.status()) from None
            report_id = status["last_success"]["report_id"]
            report = bench.execute("account_review_get", {"review_id": report_id})["report"]
            assert report["date"] == day
            assert report["sections"]["orders_and_fills"]["order_count"] == 0
            assert report["sections"]["judgment_and_deviations"]["status"] == "GENERATED", report
            section = report["sections"]["close_research"]
            row = section["symbols"][0]
            assert section["scope"] == "WATCHLIST"
            assert section["execution_authority"] is False
            assert "fields" in row["daily"], row
            assert row["daily"]["fields"]["close"]["trade_date"] == day, row
            assert row["daily"]["fields"]["close"]["price_basis"] == "RAW"
            if index == 0:
                assert row["news"]["items"][0]["source_url"] == "https://example.com/report"
            else:
                assert row["news"]["status"] == "UNAVAILABLE"
                assert section["status"] == "PARTIAL"
                assert status["state"] == "SUCCESS_PARTIAL"
            active._review_schedule.tick()
            old_ids.add(report_id)
            assert {row["review_id"] for row in reports()} == old_ids
        assert [row["date"] for row in observed_model] == list(days)
        assert calls == list(days)
        assert all(row["sections"]["close_research"]["symbols"][0]["daily_values"]["close"]
                   for row in observed_model)
        assert app._runtime.read_ledger() == finance
        assert app._runtime_qualified_capability is None
    finally:
        assert active.close(timeout_seconds=3)["state"] == "CLOSED"

    restarted = host()
    restarted._start_account_review_schedule()
    try:
        assert restarted._review_schedule.status()["last_success"]["date"] == days[1]
        assert {row["review_id"] for row in reports()} == old_ids
        assert len(observed_model) == 2
        clock.set(datetime.fromisoformat("2026-11-07T16:00:00+08:00"))
        restarted._review_schedule.tick()
        assert {row["review_id"] for row in reports()} == old_ids
    finally:
        assert restarted.close(timeout_seconds=3)["state"] == "CLOSED"



@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH",
    "model_grant": True,
    "local_model": True,
    "symbols": ["000001.SZ"],
}], indirect=True)
def test_workbench_close_review_recovers_public_news_with_unavailable_trusted_clock(personal_source, monkeypatch):
    from aq_next.data import public_stock_news
    from aq_next.paper_application import PaperApplicationError
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.research.account_review import AccountReviewService

    case = personal_source
    app = case.app
    bench = bootstrap_workbench_for(case.bootstrap)
    bench.execute("pause", {"command_key": "close-untrusted-clock-pause"})
    day = "2026-11-03"
    observed_at = "2026-11-03T16:05:00+08:00"
    monkeypatch.setattr(AccountReviewService, "_now", lambda self: datetime.fromisoformat(observed_at))
    finance = app._runtime.read_ledger()
    invoked = []
    attempts = []

    def unavailable_clock():
        invoked.append("clock")
        raise PaperApplicationError("PAPER_TRUSTED_CLOCK_STALE")

    def unexpected(*args, **kwargs):
        invoked.append("market_or_model")
        raise AssertionError("market or model dispatched after the clock refusal")

    def public_news(payload, *, profile_root, profile_lease, close_admission):
        assert profile_root == case.lease.profile_root
        assert profile_lease is case.lease and close_admission is app._close_admission
        assert payload == {"symbols": ["000001.SZ"], "days": 1}
        first = not attempts
        attempts.append(len(attempts) + 1)
        return {
            "schema_id": "AQN-PUBLIC-STOCK-NEWS/1", "symbols": payload["symbols"],
            "model_input_authorized": False, "execution_authorized": False,
            "sources": [{
                "symbol": "000001.SZ", "search_provider": "CNINFO",
                "status": "UNAVAILABLE" if first else "OBSERVED", "reason_code": None,
            }],
            "items": [] if first else [{
                "symbol": "000001.SZ", "instrument_id": "CN.SZ.000001",
                "evidence_id": "controlled-official-1", "kind": "OFFICIAL_ANNOUNCEMENT",
                "title": "Controlled public announcement", "source_url": "https://example.com/notice",
                "source_host": "example.com", "reported_publisher": "Controlled publisher",
                "publication_date": day, "publication_date_status": "OFFICIAL_SOURCE_LABEL",
                "relevance": "ISSUER_CODE_MATCH",
                "observed_at": f"{day}T16:05:0{attempts[-1]}+08:00",
                "notice_receipt_ref": f"disclosure-evidence:sha256:{attempts[-1]:064x}",
            }],
        }

    monkeypatch.setattr(app, "_research_observation_clock", unavailable_clock)
    monkeypatch.setattr(app, "_limited_analysis_snapshot_context", unexpected)
    monkeypatch.setattr(app, "research_observation_only", unexpected)
    monkeypatch.setattr(app, "explain_account_review", unexpected)
    monkeypatch.setattr(public_stock_news, "observe_profile_stock_news", public_news)

    first = bench.execute("account_review_generate", {"date": day})["report"]
    assert first["status"] == "PARTIAL"
    assert first["sections"]["close_research"]["symbols"][0]["news"]["status"] == "UNAVAILABLE"
    request = {"date": day, "refresh_if_changed": True}
    recovered = bench.execute("account_review_generate", request)["report"]
    stored = bench.execute("account_review_get", {"review_id": recovered["review_id"]})["report"]
    assert stored == recovered and stored["review_id"] != first["review_id"]
    assert stored["revision"] == 2 and stored["status"] == "PARTIAL"
    section = stored["sections"]["close_research"]
    row = section["symbols"][0]
    assert section["execution_authority"] is False
    assert row["daily"] == {"status": "UNAVAILABLE", "reasons": ["PAPER_TRUSTED_CLOCK_STALE"]}
    assert row["news"]["status"] == "AVAILABLE"
    assert row["news"]["observation_clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
    notice = row["news"]["items"][0]
    assert notice["publication_date"] == day and notice["observed_at"] == f"{day}T16:05:02+08:00"
    assert notice["source_url"] == "https://example.com/notice"
    assert notice["notice_receipt_ref"] == f"disclosure-evidence:sha256:{2:064x}"
    judgment = stored["sections"]["judgment_and_deviations"]
    assert (judgment["status"], judgment["reason"], judgment["text"]) == (
        "BLOCKED", "PAPER_TRUSTED_CLOCK_STALE", None,
    )
    assert bench.execute("account_review_generate", request)["report"] == stored
    assert invoked == ["clock"] * 3 and attempts == [1, 2, 3]
    assert app._runtime.read_ledger() == finance
