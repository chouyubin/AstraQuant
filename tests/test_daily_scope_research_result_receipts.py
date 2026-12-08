"""Focused task-source binding and own-result receipt proof checks."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json

import pytest

from aq_next.daily_scope_result_receipts import (
    DailyScopeResultReceiptError,
    validate_daily_scope_result_receipts,
)
from aq_next.daily_scope_source import daily_scope_source_view
from aq_next.data.paper_daily_source_consumer import daily_source_static_binding
from aq_next.data.paper_daily_source_rights import _current_binding
from aq_next.data.paper_market_data import PaperMarketDataError, _canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_task import _due_tick, _request


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, ensure_ascii=False, sort_keys=True,
                   separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()


def _proof_case():
    result_id = "a" * 64
    task_id = "daily-task-original"
    instruments = ("CN.SH.600000", "CN.SZ.000001")
    initial_book = {
        "account_id": "paper-account",
        "version": 20,
        "cash": "10000.00",
        "available_cash": "10000.00",
        "new_enabled": False,
        "lots": [],
        "orders": {},
    }
    orders = {}
    acceptances = []
    for index, instrument_id in enumerate(instruments):
        expected_version = 20 + index
        command_version = expected_version + 1
        command_key = "intent-" + hashlib.sha256(
            (task_id + ":" + instrument_id).encode("utf-8")
        ).hexdigest()
        order_id = "O-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()[:24]
        orders[order_id] = {
            "terms": {"instrument_id": instrument_id},
            "state": "ACCEPTED",
            "fill_progress": {"filled_quantity": 0, "fills": []},
        }
        receipt = {"state": "ACCEPTED", "order_id": order_id, "version": command_version}
        acceptances.append({
            "result_id": result_id,
            "instrument_id": instrument_id,
            "intent_action": "BUY",
            "acceptance_request": ("b" if index == 0 else "c") * 64,
            "expected_version": expected_version,
            "command_version": command_version,
            "receipt": receipt,
            "verified_receipt": dict(receipt),
            "receipt_hash": _digest(receipt),
            "research_binding_hash": "d" * 64,
            "prepared_binding_hash": ("e" if index == 0 else "f") * 64,
        })

    current_book = {
        **initial_book,
        "version": 22,
        "available_cash": "8000.00",
        "orders": orders,
    }
    original_context = {
        "schema_id": "AQN-PAPER-DAILY-RESEARCH-READS/1",
        "task_key": task_id,
        "schedule_id": "schedule-original",
        "manifest_version": 3,
        "manifest_digest": "1" * 64,
        "scope_id": "scope-original",
        "daily_scope_binding_json": "{}",
        "root_configuration_digest": "2" * 64,
        "business_symbols": ["000001.SZ", "600000.SH"],
        "read_symbols": ["000001.SZ", "600000.SH"],
        "held_instrument_ids": [],
        "live_order_instruments": [],
        "ledger_version": 20,
        "ledger_state_digest": _digest(initial_book),
        "scheduler_head": [7, "3" * 64],
        "task_clock_identity": ["2026-11-07", "lo", "hi", "controlled"],
    }
    current_context = {
        **original_context,
        "ledger_version": 22,
        "ledger_state_digest": _digest(current_book),
        "live_order_instruments": [
            {"order_id": order_id, "instrument_id": instrument_id}
            for order_id, instrument_id in zip(orders, instruments)
        ],
    }
    args = {
        "initial_book": initial_book,
        "current_book": current_book,
        "original_context": original_context,
        "current_context": current_context,
        "result_id": result_id,
        "result_task_id": task_id,
        "result_ledger_version": 20,
        "intents": tuple({"instrument_id": item, "action": "BUY"} for item in instruments),
        "acceptances": tuple(acceptances),
    }
    return args


def test_research_task_binding_uses_original_context_even_when_policy_digest_is_root(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    market = host.resources.snapshot_resolver.__self__
    task = _request(app._scheduler, _due_tick(app._scheduler))
    issued_before = dict(market._qualification_source_rights_issued)
    root_policy_digest = hashlib.sha256(
        _canonical(app.spec.policy.manifest()).encode("utf-8")
    ).hexdigest()

    with daily_scope_source_view(
        owner=market, resources=host.resources, application=app, task=task,
    ) as view:
        task_policy_digest = hashlib.sha256(
            _canonical(view.spec.policy.manifest()).encode("utf-8")
        ).hexdigest()
        assert task_policy_digest == root_policy_digest
        binding = daily_source_static_binding(market, view.spec)
        selected, checked = _current_binding(
            market, policy_digest=root_policy_digest,
            daily_source_binding=binding,
        )
        assert selected is view.spec
        assert checked == binding

        forged = dict(binding)
        forged_context = dict(binding["daily_research_read_context"])
        forged_context["task_key"] = "caller-shaped-task"
        forged["daily_research_read_context"] = forged_context
        with pytest.raises(PaperMarketDataError) as rejected:
            _current_binding(
                market, policy_digest=root_policy_digest,
                daily_source_binding=forged,
            )
        assert rejected.value.code == "PAPER_DAILY_SOURCE_BINDING_STALE"

    assert market._qualification_source_rights_issued == issued_before


def test_only_exact_sequential_same_result_acceptances_explain_book_advance():
    args = _proof_case()
    validate_daily_scope_result_receipts(**args)

    mutations = []

    wrong_result = deepcopy(args)
    wrong_result["acceptances"][0]["result_id"] = "9" * 64
    mutations.append(wrong_result)

    wrong_reconciliation = deepcopy(args)
    wrong_reconciliation["acceptances"][0]["verified_receipt"]["version"] = 99
    mutations.append(wrong_reconciliation)

    control_change = deepcopy(args)
    control_change["current_book"]["new_enabled"] = True
    control_change["current_context"]["ledger_state_digest"] = _digest(
        control_change["current_book"]
    )
    mutations.append(control_change)

    fill_change = deepcopy(args)
    first_order = next(iter(fill_change["current_book"]["orders"].values()))
    first_order["fill_progress"] = {
        "filled_quantity": 1, "fills": [{"quantity": 1}],
    }
    fill_change["current_context"]["ledger_state_digest"] = _digest(
        fill_change["current_book"]
    )
    mutations.append(fill_change)

    foreign_order = deepcopy(args)
    foreign_order["current_book"]["version"] = 23
    foreign_order["current_book"]["orders"]["foreign-order"] = {
        "terms": {"instrument_id": "CN.SH.600010"},
        "state": "ACCEPTED",
        "fill_progress": {"filled_quantity": 0, "fills": []},
    }
    foreign_order["current_context"]["ledger_version"] = 23
    foreign_order["current_context"]["ledger_state_digest"] = _digest(
        foreign_order["current_book"]
    )
    foreign_order["current_context"]["live_order_instruments"].append({
        "order_id": "foreign-order", "instrument_id": "CN.SH.600010",
    })
    mutations.append(foreign_order)

    for mutation in mutations:
        with pytest.raises(DailyScopeResultReceiptError):
            validate_daily_scope_result_receipts(**mutation)
