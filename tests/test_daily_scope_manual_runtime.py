import ast
import inspect
import textwrap

from aq_next.execution.coordinator import (
    PaperCoordinator,
    manual_daily_scope_binding_status,
)
from aq_next.runtime import ApplicationRuntime
from test_coordinator_manual_preview import manual_env


def _scope_binding():
    return {
        "schema": "AQN-PAPER-MANUAL-DAILY-SCOPE-BINDING/1",
        "account_id": "paper-account",
        "root_configuration_digest": "a" * 64,
        "scope_id": "scope-1",
        "scope_record": {"scope_id": "scope-1"},
        "scope_digest": "b" * 64,
        "schedule_id": "schedule-1",
        "schedule_version": 3,
        "schedule_digest": "c" * 64,
        "policy_id": "policy-1",
        "policy_manifest_digest": "d" * 64,
        "calendar_id": "calendar-1",
        "calendar_digest": "e" * 64,
        "observation_trading_day": "2026-09-15",
        "reference_trading_day": "2026-09-15",
        "closing": False,
        "read_symbols": ["600519.SH"],
        "held_instrument_ids": [],
        "ledger_version": 8,
        "ledger_state_digest": "f" * 64,
        "scheduler_head": [2, "1" * 64],
    }


def test_daily_scope_binding_freezes_approval_and_only_explained_positions():
    saved = _scope_binding()
    changed_book = {**saved, "ledger_version": 9, "ledger_state_digest": "0" * 64}
    assert manual_daily_scope_binding_status(saved, changed_book) == (
        "STALE", "MANUAL_ORDER_PREVIEW_STALE",
    )
    assert manual_daily_scope_binding_status(
        saved, changed_book, allow_book_change=True,
    ) is None

    changed_schedule = {**saved, "schedule_version": 4}
    assert manual_daily_scope_binding_status(
        saved, changed_schedule, allow_book_change=True,
    ) == ("INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED")

    changed_positions = {
        **saved,
        "read_symbols": ["600519.SH", "600000.SH"],
        "held_instrument_ids": ["CN.SH.600000"],
    }
    assert manual_daily_scope_binding_status(
        saved, changed_positions, allow_book_change=True,
    ) == ("INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED")
    assert manual_daily_scope_binding_status(
        saved, changed_positions, allow_book_change=True,
        allow_position_change_ids=("CN.SH.600000",),
    ) is None


def test_manual_receipt_replay_precedes_daily_scope_requalification(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    request = {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "daily-scope-replay-order",
        "operation": "SUBMIT",
        "account_id": ledger.snapshot()["account_id"],
        "expected_ledger_version": ledger.snapshot()["version"],
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "9.05",
    }
    shown = coordinator.preview_manual_order(
        request=request, account_id=request["account_id"],
        expected_ledger_version=request["expected_ledger_version"],
        target_date="2026-09-15", policy_id="paper@manual-preview/1",
        calendar_id="calendar@manual-preview/1",
    )
    assert shown["status"] == "PREVIEW_READY"
    confirm = {
        "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
        "command_key": request["command_key"],
        "preview_id": shown["preview_id"],
        "preview_digest": shown["preview_digest"],
        "expected_account_id": shown["account_id"],
        "expected_ledger_version": shown["ledger_version"],
    }
    first = coordinator.confirm_manual_order_preview(request=confirm)
    scope_calls = []

    def forbidden_scope(*_args, **_kwargs):
        scope_calls.append(True)
        raise AssertionError("durable replay must return before current scope checks")

    replay = coordinator.confirm_manual_order_preview(
        request=confirm, daily_scope_context=object(),
        daily_scope_scope=forbidden_scope,
    )
    assert replay == first
    assert scope_calls == []


def test_manual_runtime_context_api_and_coordinator_replay_order():
    for method in (
        ApplicationRuntime.preview_manual_order,
        ApplicationRuntime.confirm_manual_order_preview,
        PaperCoordinator.preview_manual_order,
        PaperCoordinator.confirm_manual_order_preview,
    ):
        assert "daily_scope_context" in inspect.signature(method).parameters

    source = inspect.getsource(PaperCoordinator.confirm_manual_order_preview)
    tree = ast.parse(textwrap.dedent(source))
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    replay_lines = [
        node.lineno for node in calls
        if isinstance(node.func, ast.Attribute)
        and node.func.attr == "_manual_preview_replay_receipt"
    ]
    scope_lines = [
        node.lineno for node in calls
        if isinstance(node.func, ast.Name) and node.func.id == "daily_scope_scope"
    ]
    assert replay_lines and scope_lines and max(replay_lines) < min(scope_lines)
