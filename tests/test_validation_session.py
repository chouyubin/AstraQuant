from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import threading

import pytest

from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.providers.budgeted import BudgetStore, ReservationStatus
import aq_next.validation_session as validation_session_module
from aq_next.validation_session import (
    ValidationSessionError,
    create_validation_session,
)


INSTRUMENT_ID = "CN.SH.600519"
GRANT_ID = "validation-test-calls@1"


def _research(session):
    state = session.status()
    return session.execute(
        "validation_research",
        {"step": state["step"], "attempt": state["attempt"]},
    )


def _accept(session, state):
    return session.execute(
        "validation_accept",
        {"result_id": state["result"]["result_id"], "instrument_id": INSTRUMENT_ID},
    )


def test_profile_lease_precedes_store_construction_and_closes_with_session(tmp_path, monkeypatch):
    original_store = validation_session_module.BudgetStore
    observed: list[ProfileLease] = []

    def checking_store(path, *, profile_lease):
        # The session must hold the profile Lease before the store is even
        # constructed, so a second acquire of the same root collides, and the
        # lease handed down must be that exact live object.  This is a factory
        # rather than a subclass because BudgetStore refuses to run as a
        # wrapper: ``_attach_config6_owner`` requires the exact original type.
        profile_lease.assert_owner()
        with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
            ProfileLease.acquire(path.parent)
        observed.append(profile_lease)
        return original_store(path, profile_lease=profile_lease)

    monkeypatch.setattr(validation_session_module, "BudgetStore", checking_store)
    session = create_validation_session(tmp_path / "validation-profiles")
    assert observed == [session.profile_lease]
    with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
        ProfileLease.acquire(session.profile_dir)
    session.close()
    with ProfileLease.acquire(session.profile_dir):
        pass


def test_validation_initialization_failure_releases_profile_lease(tmp_path, monkeypatch):
    parent = tmp_path / "validation-profiles"

    class FailingStore:
        def __init__(self, path, *, profile_lease):
            profile_lease.assert_owner()
            with pytest.raises(ProfileLeaseError, match="PROFILE_IN_USE"):
                ProfileLease.acquire(path.parent)
            raise RuntimeError("injected store failure")

    monkeypatch.setattr(validation_session_module, "BudgetStore", FailingStore)
    with pytest.raises(RuntimeError, match="injected store failure"):
        create_validation_session(parent)
    profiles = list(parent.iterdir())
    assert len(profiles) == 1
    with ProfileLease.acquire(profiles[0]):
        pass


def test_fixed_five_action_chain_uses_runtime_ledger_and_finite_budget(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    task_ids = []
    expected = ("BUY", "ADD", "REDUCE", "EXIT", "HOLD")

    for step, action in enumerate(expected):
        before = session.status()
        assert before["step"] == step
        assert before["attempt"] == 0
        assert before["action"] == action
        assert before["phase"] == "RESEARCH"
        researched = _research(session)
        task_ids.append(researched["result"]["task"]["task_id"])
        assert researched["phase"] == "ACCEPT"
        assert researched["result"]["intents"][0]["action"] == action
        provenance = researched["result"]["provenance"]
        assert provenance["model_origin"] == "TEST_SERVER"
        assert provenance["data_origin"] == "SYNTHETIC"
        assert provenance["model_real_ai_verified"] is False

        # Same step/attempt is a query-style replay after the result exists.
        assert session.execute(
            "validation_research", {"step": step, "attempt": 0}
        ) == researched
        accepted = _accept(session, researched)
        if action == "HOLD":
            assert accepted["acceptance"]["state"] == "HOLD"
            assert accepted["complete"] is True
            assert accepted["phase"] == "COMPLETE"
            assert accepted["action"] == "COMPLETE"
        else:
            assert accepted["phase"] == "CONFIRM"
            assert accepted["acceptance"]["state"] == "ACCEPTED"
            order_id = accepted["acceptance"]["order_id"]
            assert _accept(session, researched) == accepted
            advanced = session.execute("validation_advance", {"order_id": order_id})
            assert advanced["step"] == step + 1
            assert session.execute("validation_advance", {"order_id": order_id}) == advanced

    final = session.status()
    assert final["complete"] is True
    assert final["budget"]["limit_origin"] == "TEST_CALL"
    assert final["budget"]["max_calls"] == 10
    assert final["budget"]["used_calls"] == 5
    assert final["budget"]["remaining_calls"] == 5
    ledger = session.runtime.read_ledger()
    assert len(ledger["orders"]) == 4
    assert {order["state"] for order in ledger["orders"].values()} == {"FILLED"}
    assert sum(lot["quantity"] for lot in ledger["lots"]) == 0
    assert session.runtime.status()["broker_capability"] is False
    assert session.runtime.status()["live_capability"] is False

    # The durable budget store is the same store the session already owns, so
    # it is reopened with the session's exact live Lease (never a second one).
    durable_budget = BudgetStore(
        session.profile_dir / "model-budget.sqlite3",
        profile_lease=session.profile_lease,
    )
    assert durable_budget.state(GRANT_ID).used_calls == 5
    for task_id in task_ids:
        reservation = durable_budget.reservation(GRANT_ID, "research:" + task_id)
        assert reservation.status is ReservationStatus.SUCCEEDED


def test_duplicate_and_competing_requests_are_serialized_without_next_step_consumption(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    cursor = {"step": 0, "attempt": 0}
    with ThreadPoolExecutor(max_workers=8) as pool:
        researched = list(pool.map(lambda _: session.execute("validation_research", cursor), range(16)))
    result_ids = {state["result"]["result_id"] for state in researched}
    assert len(result_ids) == 1
    assert session.status()["budget"]["used_calls"] == 1

    accept_payload = {"result_id": result_ids.pop(), "instrument_id": INSTRUMENT_ID}
    with ThreadPoolExecutor(max_workers=8) as pool:
        accepted = list(pool.map(lambda _: session.execute("validation_accept", accept_payload), range(16)))
    order_ids = {state["acceptance"]["order_id"] for state in accepted}
    assert len(order_ids) == 1
    assert len(session.runtime.read_ledger()["orders"]) == 1

    advance_payload = {"order_id": order_ids.pop()}
    with ThreadPoolExecutor(max_workers=8) as pool:
        advanced = list(pool.map(lambda _: session.execute("validation_advance", advance_payload), range(16)))
    assert {state["step"] for state in advanced} == {1}
    assert session.runtime.read_ledger()["version"] == 3

    # A delayed step-0 research request becomes a read-only status query. It
    # cannot consume the ADD call reserved for step 1.
    before = session.status()
    assert session.execute("validation_research", cursor) == before
    assert session.status()["budget"]["used_calls"] == 1
    with pytest.raises(ValidationSessionError, match="CURSOR_FUTURE"):
        session.execute("validation_research", {"step": 1, "attempt": 1})


def test_pause_blocks_calls_and_pause_resume_invalidates_old_result_without_auto_resume(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    session.runtime.pause("user-pause-before-research")
    with pytest.raises(ValidationSessionError, match="SESSION_PAUSED"):
        _research(session)
    assert session.status()["budget"]["used_calls"] == 0
    assert session.runtime.read_ledger()["new_enabled"] is False

    session.runtime.resume("user-explicit-resume")
    researched = _research(session)
    result_id = researched["result"]["result_id"]
    assert session.status()["budget"]["used_calls"] == 1
    session.runtime.pause("user-pause-after-research")
    paused = session.status()
    assert paused["result"]["result_id"] == result_id
    assert session.runtime.read_ledger()["new_enabled"] is False
    session.runtime.resume("user-explicit-resume-after-research")

    with pytest.raises(ValidationSessionError, match="RESEARCH_INVALIDATED"):
        _accept(session, researched)
    invalidated = session.status()
    assert invalidated["step"] == 0
    assert invalidated["attempt"] == 1
    assert invalidated["phase"] == "RESEARCH"
    assert invalidated["result"] is None
    assert session.runtime.read_ledger()["new_enabled"] is True

    # The stale attempt remains read-only; a new attempt has a new budget key.
    assert session.execute("validation_research", {"step": 0, "attempt": 0}) == invalidated
    retried = session.execute("validation_research", {"step": 0, "attempt": 1})
    assert retried["result"]["result_id"] != result_id
    assert retried["budget"]["used_calls"] == 2
    assert _accept(session, retried)["phase"] == "CONFIRM"


def test_pause_during_research_invalidates_ineligible_result_and_allows_new_attempt(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    entered = threading.Event()
    release = threading.Event()
    original_complete = session.runtime._budget_client.complete

    def delayed_complete(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=2)
        return original_complete(*args, **kwargs)

    session.runtime._budget_client.complete = delayed_complete
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(
            session.execute,
            "validation_research",
            {"step": 0, "attempt": 0},
        )
        assert entered.wait(timeout=2)
        session.runtime.pause("pause-during-validation-research")
        session.runtime.resume("resume-during-validation-research")
        release.set()
        researched = pending.result(timeout=3)

    assert researched["result"]["acceptable_for_paper"] is False
    with pytest.raises(ValidationSessionError, match="RESEARCH_INVALIDATED"):
        _accept(session, researched)
    state = session.status()
    assert state["step"] == 0
    assert state["attempt"] == 1
    assert state["phase"] == "RESEARCH"
    assert state["result"] is None
    assert state["budget"]["used_calls"] == 1


def test_cancelled_order_is_detected_before_clock_advance_and_same_step_can_retry(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    researched = _research(session)
    accepted = _accept(session, researched)
    order_id = accepted["acceptance"]["order_id"]
    session.control("pause", "trusted-ui-pause-before-freeze")
    session.control("resume", "trusted-ui-explicit-resume")

    with pytest.raises(ValidationSessionError, match="ORDER_INVALIDATED"):
        session.execute("validation_advance", {"order_id": order_id})

    state = session.status()
    assert state["step"] == 0
    assert state["attempt"] == 1
    assert state["phase"] == "RESEARCH"
    assert session.runtime.read_ledger()["orders"][order_id]["state"] == "CANCELLED"
    retried = _research(session)
    assert retried["phase"] == "ACCEPT"
    assert retried["result"]["intents"][0]["action"] == "BUY"


def test_unknown_post_commit_acceptance_keeps_result_until_exact_receipt_recovers(tmp_path, monkeypatch):
    session = create_validation_session(tmp_path / "validation-profiles")
    researched = _research(session)
    original_submit = session.runtime._coordinator.submit_intent
    original_reconcile = session.runtime._coordinator.reconcile_intent
    lost = False

    def lose_first_receipt(*args, **kwargs):
        nonlocal lost
        receipt = original_submit(*args, **kwargs)
        if not lost:
            lost = True
            raise LedgerError("INJECTED_POST_COMMIT_FAILURE")
        return receipt

    monkeypatch.setattr(session.runtime._coordinator, "submit_intent", lose_first_receipt)
    monkeypatch.setattr(
        session.runtime._coordinator,
        "reconcile_intent",
        lambda *args, **kwargs: (_ for _ in ()).throw(LedgerError("TEMPORARY_RECEIPT_UNAVAILABLE")),
    )
    with pytest.raises(ValidationSessionError, match="ACCEPTANCE_RESULT_UNKNOWN"):
        _accept(session, researched)
    unknown = session.status()
    assert unknown["phase"] == "ACCEPT"
    assert unknown["result"]["result_id"] == researched["result"]["result_id"]
    assert len(session.runtime.read_ledger()["orders"]) == 1

    monkeypatch.setattr(session.runtime._coordinator, "reconcile_intent", original_reconcile)
    recovered = _accept(session, researched)
    assert recovered["phase"] == "CONFIRM"
    assert len(session.runtime.read_ledger()["orders"]) == 1


def test_filled_order_with_lost_confirmation_receipt_advances_from_authoritative_event(tmp_path, monkeypatch):
    session = create_validation_session(tmp_path / "validation-profiles")
    researched = _research(session)
    accepted = _accept(session, researched)
    order_id = accepted["acceptance"]["order_id"]
    original_confirm = session.runtime._coordinator.confirm
    lost = False

    def confirm_then_lose_receipt(*args, **kwargs):
        nonlocal lost
        receipt = original_confirm(*args, **kwargs)
        if not lost:
            lost = True
            raise LedgerError("INJECTED_CONFIRM_RECEIPT_LOSS")
        return receipt

    monkeypatch.setattr(session.runtime._coordinator, "confirm", confirm_then_lose_receipt)
    advanced = session.execute("validation_advance", {"order_id": order_id})
    assert advanced["step"] == 1
    assert session.runtime.read_ledger()["orders"][order_id]["state"] == "FILLED"
    assert len(session.runtime.read_ledger()["orders"]) == 1


def test_payload_cannot_select_origin_time_action_price_policy_or_order(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    initial = session.status()
    for payload in (
        {},
        {"step": 0, "attempt": 0, "synthetic": True},
        {"step": 0, "attempt": 0, "action": "EXIT"},
        {"step": 0, "attempt": 0, "time": "2099-01-01T00:00:00+08:00"},
    ):
        with pytest.raises(ValidationSessionError, match="PAYLOAD_INVALID"):
            session.execute("validation_research", payload)
    assert session.status() == initial
    assert session.status()["budget"]["used_calls"] == 0

    researched = _research(session)
    result_id = researched["result"]["result_id"]
    invalid_accepts = (
        {"result_id": result_id, "instrument_id": INSTRUMENT_ID, "quantity": 999999},
        {"result_id": result_id, "instrument_id": INSTRUMENT_ID, "target_date": "2099-01-01"},
        {"result_id": result_id, "instrument_id": INSTRUMENT_ID, "policy_id": "caller-policy"},
    )
    for payload in invalid_accepts:
        with pytest.raises(ValidationSessionError, match="PAYLOAD_INVALID"):
            session.execute("validation_accept", payload)
    with pytest.raises(ValidationSessionError, match="RESULT_BINDING_INVALID"):
        session.execute(
            "validation_accept",
            {"result_id": result_id, "instrument_id": "CN.SZ.000001"},
        )
    assert session.runtime.read_ledger()["orders"] == {}

    accepted = _accept(session, researched)
    order_id = accepted["acceptance"]["order_id"]
    for payload in (
        {"order_id": order_id, "price": "0.01"},
        {"order_id": order_id, "available_at": "1900-01-01T00:00:00+08:00"},
        {"order_id": order_id, "event": {"kind": "NO_EVENT"}},
    ):
        with pytest.raises(ValidationSessionError, match="PAYLOAD_INVALID"):
            session.execute("validation_advance", payload)
    with pytest.raises(ValidationSessionError, match="ORDER_BINDING_INVALID"):
        session.execute("validation_advance", {"order_id": "caller-order"})
    with pytest.raises(ValidationSessionError, match="ACTION_INVALID"):
        session.execute("resume", {})
    assert session.status()["phase"] == "CONFIRM"
    assert session.execute("validation_advance", {"order_id": order_id})["step"] == 1


def test_finite_budget_exhaustion_preserves_step_and_does_not_overwrite_retries(tmp_path):
    session = create_validation_session(tmp_path / "validation-profiles")
    task_ids = set()
    for attempt in range(10):
        researched = session.execute("validation_research", {"step": 0, "attempt": attempt})
        task_ids.add(researched["result"]["task"]["task_id"])
        session.runtime.pause(f"pause-{attempt}")
        session.runtime.resume(f"resume-{attempt}")
        with pytest.raises(ValidationSessionError, match="RESEARCH_INVALIDATED"):
            _accept(session, researched)
    assert len(task_ids) == 10
    before = session.status()
    assert before["step"] == 0
    assert before["attempt"] == 10
    assert before["phase"] == "RESEARCH"
    assert before["budget"]["used_calls"] == 10
    assert before["budget"]["remaining_calls"] == 0
    with pytest.raises(ValidationSessionError, match="BUDGET_EXHAUSTED"):
        session.execute("validation_research", {"step": 0, "attempt": 10})
    assert session.status() == before


def test_profiles_are_unique_default_profile_is_untouched_and_close_is_local(tmp_path):
    default_profile = tmp_path / "data" / "profile"
    default_profile.mkdir(parents=True)
    marker = default_profile / "user-marker.json"
    marker.write_text('{"owner":"user"}', encoding="utf-8")
    before = marker.read_bytes()
    parent = tmp_path / "validation-profiles"

    first = create_validation_session(parent)
    second = create_validation_session(parent)
    assert first.profile_dir != second.profile_dir
    assert first.profile_dir.parent == parent.resolve()
    assert second.profile_dir.parent == parent.resolve()
    assert marker.read_bytes() == before
    assert sorted(path.name for path in default_profile.iterdir()) == [marker.name]
    assert not (first.profile_dir / "secrets.json").exists()
    assert not (first.profile_dir / "secrets.dpapi").exists()
    json.dumps(first.status(), ensure_ascii=False, allow_nan=False)

    first.close()
    first.close()
    with pytest.raises(ValidationSessionError, match="SESSION_CLOSED"):
        first.execute("validation_research", {"step": 0, "attempt": 0})
    assert second.status()["phase"] == "RESEARCH"
