"""Configured local minute inputs through the original Backtest/Paper chain.

This is a synthetic, isolated REPLAY receipt. It does not qualify the input
for natural Paper data use or establish live executable capacity.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from dataclasses import replace
import csv
import json
from pathlib import Path
import threading

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pytest

from aq_next.backtest_runner import BacktestRunner, EVIDENCE_LABEL, generate_backtest_id
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.data.paper_market_data import (
    PaperMarketDataError,
    registered_minute_bar_source_provider_contract_ids,
)
from aq_next.data.trading_calendar import SHANGHAI
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore
from aq_next.workbench import Workbench

import _lease_support
from backtest_e2e_fixtures import (
    TODAY,
    e2e_synthetic_calendar,
    patched_e2e_replay_transport,
)


SYMBOL = "600519.SH"
TRADING_DAYS = (date(2026, 9, 24), date(2026, 9, 25))


def _minute_dataset(root: Path) -> dict[str, object]:
    entries = []
    for day in TRADING_DAYS:
        path = root / f"minute-{day.isoformat()}.csv"
        with path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=("timestamp", "open", "high", "low", "close", "volume", "amount"),
            )
            writer.writeheader()
            # The scheduler accepts around 09:32:xx. Only the 09:34 END bar
            # has a full bar_start strictly after that accepted_at, leaving
            # exactly one simulated participation opportunity per day.
            for minute in range(31, 35):
                writer.writerow({
                    "timestamp": f"{day.isoformat()}T09:{minute:02d}:00+08:00",
                    "open": "10.50",
                    "high": "10.60",
                    "low": "10.40",
                    "close": "10.50",
                    "volume": "1000",
                    "amount": "10500.00",
                })
        entries.append({
            "csv_text": path.read_bytes().decode("utf-8"),
            "source_id": "USER_LOCAL_SYNTHETIC_FIXTURE",
            "symbol": SYMBOL.split(".")[0],
            "exchange": "SSE",
            "trade_date": day.isoformat(),
            "timezone_name": "Asia/Shanghai",
            "timestamp_basis": "END",
            "volume_unit": "SHARE",
            "fields": {
                "timestamp": "timestamp",
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
                "amount": "amount",
            },
        })
    return {"label": "two day local minute fixture", "entries": entries}


def _sequence_budget_factory(profile_lease, lease_holder):
    """Return an offline local model client that says BUY then EXIT."""
    actions = ("BUY", "EXIT")
    calls = {"count": 0}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            binding = json.loads(payload["messages"][1]["content"].split("\n", 1)[0])
            with lock:
                index = min(calls["count"], len(actions) - 1)
                calls["count"] += 1
                action = actions[index]
            content = {
                "task_id": binding["task_id"],
                "snapshot_id": binding["snapshot_id"],
                "strategy_version": binding["strategy_version"],
                "intents": [
                    {
                        "instrument_id": instrument_id,
                        "action": action,
                        "rationale": "isolated local minute replay fixture",
                        "evidence_refs": [binding["evidence_refs"][0]],
                        "counter_evidence": ["synthetic fixture only"],
                        "invalidation_conditions": ["fixture input changes"],
                    }
                    for instrument_id in binding["instruments"]
                ],
            }
            raw = json.dumps({
                "choices": [{"message": {"content": json.dumps(content)}}],
                "usage": {"completion_tokens": 12},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    from aq_next.providers.budgeted import (
        BudgetGrant,
        BudgetKind,
        BudgetStore,
        BudgetedModelClient,
        EvidenceOrigin,
        ModelLocation,
        ModelServiceEvidence,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig

    def factory(profile: Path, spec):
        store_lease = lease_holder.get("run_lease") or profile_lease
        store = BudgetStore(profile / "model-budget.sqlite3", profile_lease=store_lease)
        store.register_grant(BudgetGrant(
            spec["grant_id"], spec["grant_version"], spec["account_id"],
            BudgetKind.MODEL, "USD", Decimal("5"), Decimal("1"), 100, 128,
        ))
        return BudgetedModelClient(
            store=store,
            grant_id=spec["grant_id"],
            provider_config=LLMProviderConfig(
                "openai-compatible", f"http://127.0.0.1:{server.server_port}/v1",
                spec["model_name"], spec["model_name"], 30, 2,
            ),
            api_key="controlled-test-secret",
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec["provider_id"],
            ),
            request_worst_cost="1",
            max_output_tokens=128,
            timeout_seconds=5,
        )

    def close():
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        if thread.is_alive():
            raise RuntimeError("CONFIGURED_MINUTE_MODEL_SERVER_DID_NOT_EXIT")

    return factory, close, calls


def test_two_day_configured_minute_run_settles_buy_sell_and_cold_reads_ledger(
    tmp_path, monkeypatch,
):
    patched_e2e_replay_transport(monkeypatch)
    import_payload = _minute_dataset(tmp_path)
    data_root = tmp_path / "data" / "profile"
    lease = _lease_support.at(data_root)
    import_store = MinuteReplayImportStore(data_root, profile_lease=lease)
    imported = import_store.import_dataset(import_payload)
    cold_import_store = MinuteReplayImportStore(data_root, profile_lease=lease)
    resolved_dataset = cold_import_store.resolve(imported["dataset_id"])
    captured = {}
    budget_factory, close_budget, model_calls = _sequence_budget_factory(lease, captured)
    runner = BacktestRunner(
        data_root=data_root,
        profile_lease=lease,
        today_provider=lambda: TODAY,
        calendar_factory=e2e_synthetic_calendar,
        backtest_id_factory=lambda: generate_backtest_id(
            datetime(2026, 10, 1, 8, 0, 0, tzinfo=SHANGHAI)
        ),
        budget_client_factory=budget_factory,
    )
    original_builder = runner.assembly_builder

    def capture_builder(**kwargs):
        captured["run_lease"] = kwargs["lease"]
        captured["replay_clock"] = kwargs["replay_clock"]
        app, run_state = original_builder(**kwargs)
        captured["app"] = app
        captured["market"] = run_state["market"]
        original_tick = app.tick
        captured["tick_results"] = []

        def record_tick(clock):
            captured["tick_status_before"] = dict(app.status())
            result = original_tick(clock)
            captured["tick_results"].append(dict(result))
            return result

        app.tick = record_tick
        ledger = app._runtime._ledger
        captured["same_day_sell_attempted"] = False
        captured["runtime_confirm_states"] = []

        runtime = app._runtime
        runtime_type = type(runtime)
        original_runtime_confirm = runtime_type.confirm

        def runtime_confirm_and_check_t1(
            runtime_owner, command_key, order_id, evidence,
        ):
            receipt = original_runtime_confirm(
                runtime_owner, command_key, order_id, evidence,
            )
            if runtime_owner is not runtime or captured["same_day_sell_attempted"]:
                return receipt
            snapshot = ledger.snapshot()
            order = snapshot["orders"].get(order_id)
            captured["runtime_confirm_states"].append((
                order_id,
                order.get("state") if order is not None else None,
                order.get("terms", {}).get("side") if order is not None else None,
                order.get("fill_progress", {}).get("filled_quantity", 0)
                    if order is not None else 0,
            ))
            if not (
                order is not None
                and order.get("terms", {}).get("side") == "BUY"
                and order.get("state") == "PARTIALLY_FILLED"
                and order.get("fill_progress", {}).get("filled_quantity", 0) > 0
            ):
                return receipt
            captured["same_day_sell_attempted"] = True
            try:
                app.submit_manual_order(
                    command_key="backtest:t1-same-day-sell-rejection@1",
                    instrument_id="CN.SH.600519",
                    side="SELL",
                    quantity=100,
                    limit_price="10.50",
                )
            except Exception as exc:
                captured["same_day_sell_code"] = getattr(
                    exc, "code", type(exc).__name__,
                )
                captured["same_day_sell_error"] = str(exc)
            else:
                captured["same_day_sell_code"] = "ACCEPTED_UNEXPECTEDLY"

            cross_account_snapshot = dict(snapshot)
            cross_account_snapshot["account_id"] = "another-account"
            try:
                captured["market"].resolve_partial_order(
                    cross_account_snapshot, order_id,
                )
            except PaperMarketDataError as exc:
                captured["cross_account_code"] = exc.code

            # Exercise the binding's independent watermark rejection while
            # the replay is live, then restore the verified watermark.
            binding = captured["market"]._configured_minute_replay_partial_binding
            previous_lower = binding._last_lower
            previous_upper = binding._last_upper
            future = captured["replay_clock"].replay_now() + timedelta(hours=1)
            binding._last_lower = future
            binding._last_upper = future
            try:
                captured["market"].partial_simulation_closeout_contract()
            except PaperMarketDataError as exc:
                captured["clock_rollback_code"] = exc.code
            finally:
                binding._last_lower = previous_lower
                binding._last_upper = previous_upper
            return receipt

        monkeypatch.setattr(runtime_type, "confirm", runtime_confirm_and_check_t1)
        captured["policy"] = ledger.policies["backtest-policy@1"]
        captured["calendar_id"] = run_state["spec"].calendar_id
        captured["calendar_days"] = tuple(run_state["spec"].calendar_days)
        return app, run_state

    runner.assembly_builder = capture_builder
    workbench = Workbench(data_root, profile_lease=lease)
    workbench._backtest_runner_instance = runner
    workbench._minute_replay_import_store_instance = import_store
    try:
        submitted = workbench.execute("backtest_run", {
            "symbols": [SYMBOL],
            "start_date": TRADING_DAYS[0].isoformat(),
            "end_date": TRADING_DAYS[-1].isoformat(),
            "initial_cash": "10000.00",
            "clock_speed": 1,
            "minute_dataset_id": imported["dataset_id"],
        })
        backtest_id = submitted.get("backtest_id") or submitted.get(
            "candidate_backtest_id"
        )
        assert isinstance(backtest_id, str), submitted
        worker = workbench._close_workers[backtest_id]["thread"]
        worker.join(timeout=180)
        assert not worker.is_alive(), "original Workbench replay worker did not finish"
        ticket = workbench._backtest_submissions[backtest_id][1]
        committed = runner.submission_status(ticket)
        assert committed["submission_status"] == "COMMITTED", committed
        assert committed["receipt"]["minute_dataset_id"] == imported["dataset_id"]
        assert committed["receipt"]["minute_dataset_digest"] == resolved_dataset.content_digest

        assert submitted["evidence_label"] == EVIDENCE_LABEL
        final = runner.status(backtest_id)
        assert final["status"] == "COMPLETED", final
        assert final["days_total"] == final["days_done"] == 2, final
        assert model_calls["count"] == 2, {
            "calls": model_calls["count"],
            "tick_status_before": captured.get("tick_status_before"),
            "tick_results": captured.get("tick_results"),
        }

        report = runner.report(backtest_id)
        expected_dataset_receipt = resolved_dataset.dataset.receipt()
        assert report["minute_dataset_id"] == imported["dataset_id"]
        assert report["minute_dataset_digest"] == resolved_dataset.content_digest
        assert report["minute_replay_input"] == expected_dataset_receipt
        orders = report["orders"]
        fills = report["fills"]
        partial_buys = [
            row for row in orders
            if row.get("side") == "BUY"
            and row.get("target_date") == TRADING_DAYS[0].isoformat()
        ]
        filled_sells = [row for row in orders if row.get("side") == "SELL" and row.get("state") == "FILLED"]
        assert len(partial_buys) == 1 and partial_buys[0]["state"] == "CANCELLED", orders
        assert len(filled_sells) == 1 and filled_sells[0]["target_date"] == TRADING_DAYS[-1].isoformat(), orders
        assert captured["same_day_sell_attempted"] is True, captured.get("runtime_confirm_states")
        assert captured["same_day_sell_code"] == "MANUAL_ORDER_REJECTED"
        assert "INSUFFICIENT_SELLABLE" in captured["same_day_sell_error"]
        assert captured["clock_rollback_code"] == "PAPER_PARTIAL_CLOCK_REGRESSION"
        assert fills and len(fills) == 2 and all(row.get("state") == "FILLED" for row in fills), fills
        assert {row.get("side") for row in fills} == {"BUY", "SELL"}
        assert all(row.get("fill_quantity") == 100 for row in fills), fills
        assert all(row.get("source_provider") == "BACKTEST-HISTORY-REPLAY" for row in fills), fills
        assert report["fees"]["status"] == "REPORTED", report["fees"]
        assert report["evidence_label"] == "CONTROLLED/REPLAY"

        profile = runner.profile_path(backtest_id)
        registry = json.loads((profile / "backtest-runs.json").read_text(encoding="utf-8"))
        entry = registry["runs"][backtest_id]
        assert entry["minute_dataset_id"] == imported["dataset_id"]
        assert entry["minute_dataset_digest"] == resolved_dataset.content_digest
        receipt = entry["minute_replay_input"]
        assert receipt == expected_dataset_receipt
        assert receipt["rights_status"] == "UNKNOWN"
        assert receipt["publisher_available_at_status"] == "UNKNOWN"
        assert receipt["queue_fill_evidence"] is False
        assert receipt["executable_capacity_evidence"] is False
        assert receipt["paper_data_eligible"] is False

        cold_runner = BacktestRunner(
            data_root=data_root,
            profile_lease=lease,
            today_provider=lambda: TODAY,
            calendar_factory=e2e_synthetic_calendar,
            budget_client_factory=budget_factory,
        )
        cold_report = cold_runner.report(backtest_id)
        assert cold_report["minute_dataset_id"] == imported["dataset_id"]
        assert cold_report["minute_dataset_digest"] == resolved_dataset.content_digest
        assert cold_report["minute_replay_input"] == expected_dataset_receipt

        with lease.operation():
            with lease.child_profile_operation(profile) as cold_lease:
                cold_reader = PaperLedgerStore(
                    profile / "paper.sqlite3",
                    policies={"backtest-policy@1": captured["policy"]},
                    calendars={captured["calendar_id"]: captured["calendar_days"]},
                    profile_lease=cold_lease,
                )
                cold_state = cold_reader.snapshot()
        cold_buy = next(
            row for row in cold_state["orders"].values()
            if row.get("terms", {}).get("side") == "BUY"
        )
        buy_progress = cold_buy["fill_progress"]
        assert cold_buy["state"] == "CANCELLED"
        assert (
            buy_progress["filled_quantity"],
            buy_progress["cancelled_quantity"],
            buy_progress["remaining_quantity"],
        ) == (100, 100, 0)
        assert len(buy_progress["fills"]) == 1
        local_evidence = cold_buy["result"]["evidence"]
        assert local_evidence["origin"] == "SYNTHETIC"
        assert local_evidence["rights_status"] == "UNKNOWN"
        assert local_evidence["publisher_available_at_status"] == "UNKNOWN"
        assert local_evidence["queue_fill_evidence"] is False
        assert local_evidence["executable_capacity_evidence"] is False
        assert local_evidence["paper_data_eligible"] is False
        unconfigured_policy = replace(
            captured["policy"],
            configured_minute_replay_provider_contract_id=None,
        )
        with pytest.raises(LedgerError) as unconfigured_event:
            unconfigured_policy.validate_event(
                OrderTerms(**cold_buy["terms"]), local_evidence,
            )
        assert unconfigured_event.value.code == "EVENT_BINDING_INVALID"
        assert (
            "AQN-BACKTEST-CONFIGURED-MINUTE-REPLAY-PARTIAL/1"
            not in registered_minute_bar_source_provider_contract_ids()
        )
        cold_sell = next(
            row for row in cold_state["orders"].values()
            if row.get("terms", {}).get("side") == "SELL"
        )
        assert cold_sell["state"] == "FILLED"
        assert cold_sell["fill_progress"]["filled_quantity"] == 100
        assert Decimal(cold_state["cash"]) > 0
        assert not any(lot.get("quantity", 0) > 0 for lot in cold_state["lots"])

        assert captured["cross_account_code"] == "PAPER_PARTIAL_REPLAY_ACCOUNT_MISMATCH"
    finally:
        close_budget()
        lease.close()
        _lease_support.clear()
