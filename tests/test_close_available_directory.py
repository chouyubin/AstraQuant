"""Controlled permanent close directory over original Session and Runtime owners."""

from copy import deepcopy
import re
from types import SimpleNamespace

import pytest

import test_close_available as close_fixtures
import test_close_available_audit as audit_fixtures
from test_close_available_preview_chain import (
    CALENDAR_ID, _confirm, _preview, _reopen, make_env,
)
from aq_next.execution.close_available import build_plan
from aq_next.execution.close_available import CloseAvailableError
from aq_next.paper_session import PaperSessionError, PaperSessionStore
from aq_next.runtime import ApplicationRuntimeError


def _legacy_plan(env, key):
    state = env.ledger.snapshot()
    plan = build_plan(
        command_key=key, state=state, target_date=close_fixtures.TARGET,
        policy=env.policy, policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID,
        price_resolver=env.raw._price_resolver,
    )
    env.runtime._session_store.record_close_available_plan(
        command_key=key, plan=plan, ledger_state=state,
    )
    return plan


def _forbidden(*_args, **_kwargs):
    raise AssertionError("directory reads must not submit, prepare, replay, repair, or load the full Session")


def _read_only_page(env, monkeypatch, **kwargs):
    before_ledger = env.ledger.snapshot()
    before_session = env.runtime._session_store.load()
    with monkeypatch.context() as scope:
        for name in (
            "submit_manual_order", "close_available", "confirm_close_available_preview",
            "prepare_close_available_replay", "_restore_persistent_handles",
            "_finalize_recovery_repairs", "_assert_runtime_active",
        ):
            scope.setattr(env.runtime, name, _forbidden)
        scope.setattr(env.runtime._session_store, "load", _forbidden)
        scope.setattr(env.runtime._session_store, "load_close_available_plan", _forbidden)
        scope.setattr(env.ledger, "_transaction", _forbidden)
        page = env.runtime.list_close_available_results(**kwargs)
    assert env.ledger.snapshot() == before_ledger
    assert env.runtime._session_store.load() == before_session
    assert page["schema"] == "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1"
    assert page["read_only"] is True and page["order"] == "SEQUENCE_DESC"
    assert page["financial_state_scope"] == "CURRENT_READ_NOT_CUT_SNAPSHOT"
    return page


def test_directory_fixed_cut_current_results_and_cold_runtime_discovery(make_env, monkeypatch):
    from aq_next.execution.close_available_directory import list_close_available_results_from_session

    env = make_env()
    _legacy_plan(env, "legacy-before-confirmed")
    _shown, confirm = _preview(env, "discover-without-browser-key")
    accepted = _confirm(env, confirm)
    assert accepted["status"] == "SUBMITTED"
    _legacy_plan(env, "legacy-newest-at-cut")

    first = _read_only_page(env, monkeypatch, limit=1)
    assert [item["command_key"] for item in first["items"]] == ["legacy-newest-at-cut"]
    assert first["next_cursor"] is not None
    through = first["through"]
    assert set(through) == {"sequence", "digest"}
    _legacy_plan(env, "new-plan-beyond-cut")
    second = _read_only_page(env, monkeypatch, cursor=first["next_cursor"], limit=1)
    assert second["through"] == through
    item_before = second["items"][0]
    assert item_before["command_key"] == confirm["command_key"]
    assert item_before["record_status"] == "VALID"
    assert item_before["current_result_available"] is True
    assert item_before["result_locator"] == {"command_key": confirm["command_key"]}
    assert item_before["summary"]["submitted_quantity"] == 200
    assert item_before["summary"]["pending_fill_quantity"] == 200
    assert item_before["summary"]["filled_quantity"] == 0
    assert re.fullmatch(r"[0-9a-f]{64}", item_before["attention_digest"])

    # The change digest excludes the incidental current Ledger version. The
    # supplied result is the real Runtime result with only that field changed.
    base_result = env.runtime.read_close_available_result(command_key=confirm["command_key"])
    version_only = deepcopy(base_result)
    version_only["ledger_version"] += 17
    projected = list_close_available_results_from_session(
        env.runtime._session_store, cursor=first["next_cursor"], limit=1,
        result_reader=lambda _plan: version_only,
    )
    assert projected["items"][0]["ledger_version"] == version_only["ledger_version"]
    assert projected["items"][0]["state_digest"] == item_before["state_digest"]
    assert projected["items"][0]["attention_digest"] == item_before["attention_digest"]

    first_order_id = accepted["operation_receipt"]["items"][0]["receipts"][0]["order_id"]
    audit_fixtures._fill(env.original_bundle, first_order_id)
    refreshed = _read_only_page(env, monkeypatch, cursor=first["next_cursor"], limit=1)
    item_after = refreshed["items"][0]
    assert refreshed["through"] == through
    assert item_after["sequence"] == item_before["sequence"]
    assert item_after["summary"]["filled_quantity"] == 100
    assert item_after["summary"]["pending_fill_quantity"] == 100
    assert item_after["state_digest"] != item_before["state_digest"]
    assert item_after["attention_digest"] == item_before["attention_digest"]
    completed = deepcopy(env.runtime.read_close_available_result(command_key=confirm["command_key"]))
    completed["completion_state"] = "ORDERS_TERMINAL"
    completed["items"][0].update(filled_quantity=200, pending_fill_quantity=0)
    for order in completed["items"][0]["order_states"]:
        order["state"] = "FILLED"
    completed_projection = list_close_available_results_from_session(
        env.runtime._session_store, cursor=first["next_cursor"], limit=1,
        result_reader=lambda _plan: completed,
    )
    assert completed_projection["items"][0]["state_digest"] != item_after["state_digest"]
    assert completed_projection["items"][0]["attention_digest"] == item_after["attention_digest"]
    abnormal_terminal = deepcopy(completed)
    abnormal_terminal["items"][0].update(filled_quantity=100, terminal_without_fill_quantity=100)
    abnormal_terminal["items"][0]["order_states"][0]["state"] = "CANCELLED"
    abnormal_projection = list_close_available_results_from_session(
        env.runtime._session_store, cursor=first["next_cursor"], limit=1,
        result_reader=lambda _plan: abnormal_terminal,
    )
    assert abnormal_projection["items"][0]["attention_digest"] != completed_projection["items"][0]["attention_digest"]
    third = _read_only_page(env, monkeypatch, cursor=second["next_cursor"], limit=1)
    assert third["through"] == through
    assert [row["command_key"] for row in third["items"]] == ["legacy-before-confirmed"]
    assert third["next_cursor"] is None

    recovered, ledger, _store = _reopen(env)
    before_cold_read = ledger.snapshot()
    discovered = recovered.list_close_available_results(limit=20)
    by_key = {row["command_key"]: row for row in discovered["items"]}
    assert set(by_key) == {
        "legacy-before-confirmed", "discover-without-browser-key",
        "legacy-newest-at-cut", "new-plan-beyond-cut",
    }
    detail = recovered.read_close_available_result(**by_key[confirm["command_key"]]["result_locator"])
    assert detail["items"][0]["submitted_quantity"] == 200
    assert detail["items"][0]["filled_quantity"] == 100
    assert ledger.snapshot() == before_cold_read


def test_cold_session_keeps_unknown_financial_results_and_bounded_summary(make_env, monkeypatch):
    from aq_next.execution.close_available_directory import list_close_available_results_from_session

    instruments = tuple(f"CN.SH.{600000 + index:06d}" for index in range(10))
    lots = [{**close_fixtures._lot(f"directory-lot-{index}", 100), "instrument_id": instrument}
            for index, instrument in enumerate(instruments)]
    env = make_env(lots=lots, instruments=instruments)
    plan = _legacy_plan(env, "cold-ten-instruments")
    cold = PaperSessionStore.open(
        env.profile, profile_lease=env.lease, configuration_digest="0" * 64,
    )
    before_ledger, before_session = env.ledger.snapshot(), cold.load()
    with monkeypatch.context() as scope:
        scope.setattr(cold, "load", _forbidden)
        scope.setattr(cold, "load_close_available_plan", _forbidden)
        page = list_close_available_results_from_session(cold, limit=20)
    assert len(page["items"]) == 1
    item = page["items"][0]
    assert item["command_key"] == plan["command_key"] and item["record_status"] == "VALID"
    assert item["current_result_available"] is False
    assert item["status"] == "UNKNOWN"
    assert re.fullmatch(r"[0-9a-f]{64}", item["attention_digest"])
    assert item["ledger_version"] is None
    summary = item["summary"]
    assert summary["instrument_count"] == 10
    assert len(summary["instruments"]) == 8 and summary["instruments_truncated"] is True
    assert summary["initial_held_quantity"] == 1000
    assert summary["estimated_fee_total"] is None
    for name in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                 "terminal_without_fill_quantity", "residual_quantity"):
        assert summary[name] is None, (name, summary[name])
    assert cold.load() == before_session
    assert env.ledger.snapshot() == before_ledger


def test_directory_rejects_noncanonical_limits_and_invalid_cursors_without_mutation(make_env):
    env = make_env()
    _legacy_plan(env, "directory-input-validation")
    before_ledger, before_session = env.ledger.snapshot(), env.runtime._session_store.load()
    for bad_limit in (False, True, 0, -1, 51, 1.0, "1", None):
        with pytest.raises((ApplicationRuntimeError, PaperSessionError, ValueError)) as caught:
            env.runtime.list_close_available_results(limit=bad_limit)
        assert getattr(caught.value, "code", str(caught.value)) == "PAPER_SESSION_CLOSE_PAGE_LIMIT_INVALID"
    for bad_cursor in ("", "x" * 4097, False, 2, {}, "not-a-valid-directory-cursor"):
        with pytest.raises((ApplicationRuntimeError, PaperSessionError, ValueError)) as caught:
            env.runtime.list_close_available_results(cursor=bad_cursor, limit=1)
        assert getattr(caught.value, "code", str(caught.value)) == "PAPER_SESSION_CLOSE_CURSOR_INVALID"
    assert env.ledger.snapshot() == before_ledger
    assert env.runtime._session_store.load() == before_session


def test_unavailable_committed_proof_keeps_all_financial_progress_unknown(make_env, monkeypatch):
    import aq_next.execution.close_available as close_module

    env = make_env()
    _shown, confirm = _preview(env, "committed-proof-unavailable")
    accepted = _confirm(env, confirm)
    assert accepted["status"] == "SUBMITTED"
    before = env.ledger.snapshot()
    assert len(before["orders"]) == 2

    def unavailable(*_args, **_kwargs):
        raise CloseAvailableError("CLOSE_AVAILABLE_RECEIPT_UNVERIFIED")

    with monkeypatch.context() as scope:
        scope.setattr(close_module, "read_exact_manual_proof", unavailable)
        page = _read_only_page(env, monkeypatch, limit=20)
    assert len(page["items"]) == 1
    item = page["items"][0]
    assert item["command_key"] == confirm["command_key"]
    assert item["record_status"] == "VALID"
    assert item["status"] == "RECOVERY_REQUIRED"
    assert item["current_result_available"] is True
    assert item["ledger_version"] == before["version"]
    assert item["error_code"] == "CLOSE_AVAILABLE_RESULT_UNKNOWN"
    assert item["summary"]["initial_held_quantity"] == 200
    assert item["summary"]["planned_quantity"] == 200
    for name in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                 "terminal_without_fill_quantity", "residual_quantity"):
        assert item["summary"][name] is None, (name, item["summary"][name])
    assert env.ledger.snapshot() == before


def test_corrupt_page_projection_digests_bind_session_and_sequence():
    from aq_next.execution.close_available_directory import list_close_available_results_from_session

    # Pure DTO projection: Session-shaped CORRUPT rows are supplied explicitly.
    # This does not claim to exercise Session corruption detection or repair.
    page = {
        "schema": "AQN-CLOSE-AVAILABLE-PLAN-PAGE/1", "account_id": "controlled-account",
        "session_id": "controlled-session-a", "through": {"sequence": 2, "digest": "a" * 64},
        "items": [
            {"sequence": seq, "command_key": None, "record_status": "CORRUPT",
             "error_code": "PAPER_SESSION_CLOSE_PLAN_INVALID"}
            for seq in (2, 1)
        ],
        "next_cursor": None, "limit": 20, "scanned_count": 2, "scan_limit": 256,
    }

    def project(source):
        session_shaped_input = SimpleNamespace(list_close_available_plans=lambda **_: deepcopy(source))
        return list_close_available_results_from_session(session_shaped_input)

    projected = project(page)
    first, second = projected["items"]
    assert first["command_key"] is None and second["command_key"] is None
    for field in ("state_digest", "attention_digest"):
        assert re.fullmatch(r"[0-9a-f]{64}", first[field])
        assert re.fullmatch(r"[0-9a-f]{64}", second[field])
        assert first[field] != second[field]
    assert project(page) == projected

    known_key_page = deepcopy(page)
    known_key_page["items"] = [{**page["items"][0], "command_key": "same-corrupt-command"}]
    scope_a = project(known_key_page)["items"][0]
    other_session = {**known_key_page, "session_id": "controlled-session-b"}
    scope_b = project(other_session)["items"][0]
    assert scope_a["command_key"] == scope_b["command_key"]
    assert scope_a["sequence"] == scope_b["sequence"]
    assert scope_a["state_digest"] != scope_b["state_digest"]
    assert scope_a["attention_digest"] != scope_b["attention_digest"]


def test_unsupported_legacy_keys_remain_discoverable_without_result_reader(make_env, monkeypatch):
    from aq_next.execution.close_available_directory import list_close_available_results_from_session

    env = make_env()
    legacy_keys = ("legacy-" + "x" * 250, "legacy-\x00-control-key", "   ")
    for key in legacy_keys:
        _legacy_plan(env, key)
    store = env.runtime._session_store
    before_ledger, before_session = env.ledger.snapshot(), store.load()
    calls = []

    def forbidden_reader(plan):
        calls.append(plan["command_key"])
        raise AssertionError("unsupported legacy key must not call the current-result reader")

    with monkeypatch.context() as scope:
        scope.setattr(store, "load", _forbidden)
        scope.setattr(store, "load_close_available_plan", _forbidden)
        scope.setattr(env.ledger, "_transaction", _forbidden)
        page = list_close_available_results_from_session(store, limit=20, result_reader=forbidden_reader)
    by_key = {item["command_key"]: item for item in page["items"]}
    assert set(by_key) == set(legacy_keys)
    assert calls == []
    for key in legacy_keys:
        item = by_key[key]
        assert item["command_key"] == key and item["record_status"] == "VALID"
        assert item["status"] == "UNKNOWN" and item["current_result_available"] is False
        assert item["ledger_version"] is None
        assert item["error_code"] == "CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED"
        assert item["summary"]["initial_held_quantity"] == 200
        assert item["summary"]["planned_quantity"] == 200
        assert item["summary"]["estimated_fee_total"] is None
        for name in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                     "terminal_without_fill_quantity", "residual_quantity"):
            assert item["summary"][name] is None
    assert env.ledger.snapshot() == before_ledger
    assert store.load() == before_session
