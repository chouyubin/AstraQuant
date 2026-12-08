"""Controlled CLOSE_AVAILABLE preview/confirm through original financial owners."""

from datetime import datetime
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

import _lease_support
import test_close_available as close_fixtures
import test_close_available_audit as audit_fixtures
import test_coordinator_manual_preview as manual_fixtures
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.close_available import build_plan
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.paper_risk_gate import PaperRiskGate
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError


PREVIEW_REQUEST = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_REQUEST = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"
CALENDAR_ID = "calendar@close/1"
SECOND = "CN.SZ.000001"


@pytest.fixture
def make_env(tmp_path, monkeypatch):
    _lease_support.open_for(tmp_path)
    schedulers = []
    original_authority_open = ProfileCutAuthority.open
    monkeypatch.setattr(
        ProfileCutAuthority, "open",
        classmethod(lambda cls, root=None: original_authority_open(
            tmp_path / "isolated-migration-authority" if root is None else root
        )),
    )

    def build(*, lots=None, instruments=(close_fixtures.SYMBOL,)):
        policy = paper_default_policy_from_config(
            policy_id="paper@close/1", known_at="2026-09-21T00:00:00+08:00",
            instruments=instruments, max_position_lots=10,
        )
        with monkeypatch.context() as scope:
            scope.setattr(close_fixtures, "_policy", lambda: policy)
            bundle = close_fixtures._runtime_bundle(
                tmp_path, lots=lots if lots is not None else [close_fixtures._lot("preview-held", 200)],
            )
        profile, lease, clock, policy, snapshots, ledger, runtime = bundle
        clock.commit_reading = clock.__call__
        scheduler = PaperScheduler.create(
            profile, profile_lease=lease,
            manifest=ScheduleManifest(
                schedule_id="close-preview-control", version=1, calendar_id=CALENDAR_ID,
                trading_days=close_fixtures.CALENDAR, run_times=("10:00:00",),
                window_start="09:30:00", window_end="14:55:00", freeze_time="15:00:00",
            ),
            command_key="create-close-preview-control", runner=lambda _task: {},
        )
        schedulers.append(scheduler)
        runtime.bind_emergency_control_owner(scheduler)
        raw = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        quotes = {close_fixtures.SYMBOL: "9.05"}
        raw._price_resolver = lambda instrument, _day, _side: quotes.get(instrument)
        return SimpleNamespace(
            profile=profile, lease=lease, clock=clock, policy=policy, snapshots=snapshots,
            ledger=ledger, runtime=runtime, scheduler=scheduler, raw=raw, quotes=quotes,
            original_bundle=bundle,
        )

    try:
        yield build
    finally:
        for scheduler in schedulers:
            scheduler.close()
        _lease_support.clear()


def _request(env, key):
    state = env.ledger.snapshot()
    return {
        "schema": PREVIEW_REQUEST, "command_key": key, "operation": "CLOSE_AVAILABLE",
        "account_id": state["account_id"], "expected_ledger_version": state["version"],
    }


def _preview(env, key):
    shown = env.runtime.preview_close_available(
        request=_request(env, key), policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID,
    )
    assert shown["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
    assert shown["status"] == "PREVIEW_READY", shown
    assert shown["operation"] == "CLOSE_AVAILABLE" and shown["confirmable"] is True
    return shown, {
        "schema": CONFIRM_REQUEST, "command_key": key,
        "preview_id": shown["preview_id"], "preview_digest": shown["preview_digest"],
        "expected_account_id": shown["account_id"], "expected_ledger_version": shown["ledger_version"],
    }


def _confirm(env, request):
    return env.runtime.confirm_close_available_preview(request=request)


def _reopen(env, *, strategy_version="CLOSE-TEST@1", configuration_digest="0" * 64):
    store = PaperSessionStore.open(
        env.profile, profile_lease=env.lease, configuration_digest=configuration_digest,
    )
    ledger = PaperLedgerStore(
        env.profile / "paper.sqlite3", profile_lease=env.lease,
        policies={env.policy.policy_id: env.policy}, calendars={CALENDAR_ID: close_fixtures.CALENDAR},
        clock=env.clock,
    )
    raw = PaperCoordinator(
        ledger, env.profile / "paper-jobs.sqlite3", profile_lease=env.lease,
        price_resolver=env.raw._price_resolver,
    )
    runtime = ApplicationRuntime(
        profile_dir=env.profile, snapshot_store=env.snapshots, budget_client=object(),
        ledger=ledger, coordinator=raw, strategy_version=strategy_version,
        research_clock=lambda: datetime.fromisoformat(env.clock.value), session_store=store,
    )
    runtime.bind_emergency_control_owner(env.scheduler)
    return runtime, ledger, store


def test_preview_is_read_only_and_exact_confirmation_is_idempotent(make_env):
    env = make_env()
    before = env.ledger.snapshot()
    shown, confirm = _preview(env, "preview-close-once")
    assert env.ledger.snapshot() == before
    assert env.runtime._session_store.load_close_available_plan(confirm["command_key"]) is None
    item = shown["impact"]["items"][0]
    assert item["planned_quantity"] == 200
    assert Decimal(item["estimated_fee_total"]) > 0
    assert sum(child["quantity"] for child in item["children"]) == 200
    assert Decimal(shown["impact"]["estimated_fee_total"]) == sum(
        Decimal(child["estimated_fee_total"]) for child in item["children"]
    )
    assert shown["impact"]["fee_estimate_scope"] == "PLANNED_CHILDREN_ONLY"

    result = _confirm(env, confirm)
    assert result["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
    assert result["status"] == "SUBMITTED", json.dumps(result, ensure_ascii=False)
    receipt = result["operation_receipt"]
    assert receipt["items"][0]["submitted_quantity"] == 200
    after = env.ledger.snapshot()
    assert len(after["orders"]) == 2
    assert all(row["state"] == "ACCEPTED" for row in after["orders"].values())
    assert after["lots"] == before["lots"]  # Submission is not a fill.
    replay = _confirm(env, confirm)
    assert replay == result
    assert env.ledger.snapshot() == after


def test_wrong_account_token_and_version_never_submit(make_env):
    env = make_env()
    before = env.ledger.snapshot()
    invalid_preview = {**_request(env, "wrong-preview-account"), "account_id": "other-account"}
    shown = env.runtime.preview_close_available(
        request=invalid_preview, policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID,
    )
    assert shown["status"] == "STALE"
    assert shown["confirmable"] is False
    for index, patch in enumerate((
        {"expected_account_id": "other-account"}, {"preview_id": "other-preview"},
        {"preview_digest": "0" * 64}, {"expected_ledger_version": before["version"] + 1},
    )):
        _shown, confirm = _preview(env, f"invalid-close-{index}")
        try:
            refused = _confirm(env, {**confirm, **patch})
        except ApplicationRuntimeError as exc:
            assert exc.code in {
                "MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT", "MANUAL_ORDER_PREVIEW_INVALIDATED",
                "MANUAL_ORDER_PREVIEW_STALE", "MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID",
            }
        else:
            assert refused["status"] in {"STALE", "INVALIDATED", "REJECTED", "NOT_READY"}, refused
            assert refused["operation_receipt"] is None
        assert env.ledger.snapshot() == before
    with pytest.raises(ApplicationRuntimeError):
        _confirm(env, {**confirm, "quantity": 100})
    assert env.ledger.snapshot() == before


@pytest.mark.parametrize("change", ["quote", "risk", "policy", "ledger", "newlot"])
def test_changed_reviewed_inputs_require_another_preview(make_env, change):
    env = make_env()
    if change == "risk":
        env.raw.risk_gate = manual_fixtures.VersionedRiskGate()
    _shown, confirm = _preview(env, "changed-close-" + change)
    if change == "quote":
        env.quotes[close_fixtures.SYMBOL] = "9.06"
    elif change == "risk":
        env.raw.risk_gate.version = "risk@2"
    elif change == "policy":
        env.ledger.policies[env.policy.policy_id] = paper_default_policy_from_config(
            policy_id=env.policy.policy_id, known_at="2026-09-21T00:00:00+08:00",
            instruments=(close_fixtures.SYMBOL,), max_position_lots=11,
        )
    else:
        accepted = env.runtime.submit_manual_order(
            command_key="intervening-buy-" + change, instrument_id=close_fixtures.SYMBOL,
            side="BUY", quantity=100, limit_price="9.05", policy_id=env.policy.policy_id,
            calendar_id=CALENDAR_ID,
        )
        if change == "newlot":
            audit_fixtures._fill(env.original_bundle, accepted["order_id"])
            assert len(env.ledger.snapshot()["lots"]) == 2
    before_confirm = env.ledger.snapshot()
    refused = _confirm(env, confirm)
    assert refused["status"] == ("INVALIDATED" if change in {"risk", "policy"} else "STALE"), refused
    assert refused["operation_receipt"] is None
    assert env.ledger.snapshot() == before_confirm


def test_old_preview_cannot_cross_a_new_strategy_session(make_env):
    env = make_env()
    _shown, confirm = _preview(env, "strategy-close")
    before = env.ledger.snapshot()
    # Exercise the original Session rebind in an isolated fixture. This is
    # not a test of the separate user-approval workflow for strategy adoption.
    PaperSessionStore.create(
        env.profile, profile_lease=env.lease, ledger_state=before,
        strategy_version="CLOSE-TEST@2", configuration_digest="1" * 64,
        jobs_path=env.raw.jobs_path, rebind=True,
        archive_path=env.profile / "previous-strategy-session.sqlite3",
    )
    current, ledger, _store = _reopen(
        env, strategy_version="CLOSE-TEST@2", configuration_digest="1" * 64,
    )
    refused = current.confirm_close_available_preview(request=confirm)
    assert refused["status"] == "INVALIDATED", refused
    assert refused["operation_receipt"] is None
    assert ledger.snapshot() == before


def test_partial_commit_lost_session_receipt_recovers_without_duplicate_children(make_env, monkeypatch):
    env = make_env()
    _shown, confirm = _preview(env, "lost-close-receipt")
    original = env.runtime._session_store.record_control
    submitted = 0

    def lose_second_receipt(**kwargs):
        nonlocal submitted
        if kwargs["action"] == "MANUAL_ORDER":
            submitted += 1
            if submitted == 2:
                raise OSError("controlled interruption after second child commit")
        return original(**kwargs)

    monkeypatch.setattr(env.runtime._session_store, "record_control", lose_second_receipt)
    interrupted = _confirm(env, confirm)
    assert interrupted["status"] in {"PARTIAL", "RECOVERY_REQUIRED"}, interrupted
    committed_ids = set(env.ledger.snapshot()["orders"])
    assert len(committed_ids) == 2
    recovered, ledger, store = _reopen(env)
    result = recovered.confirm_close_available_preview(request=confirm)
    assert result["status"] == "SUBMITTED", result
    assert set(ledger.snapshot()["orders"]) == committed_ids
    assert result["operation_receipt"]["items"][0]["submitted_quantity"] == 200
    before_replay = ledger.snapshot()
    assert recovered.confirm_close_available_preview(request=confirm) == result
    assert ledger.snapshot() == before_replay
    _meta, rows = store.load()
    assert sum(kind == "CLOSE_AVAILABLE_PLAN" for _key, kind, _body, _hash, _seq in rows) == 1


def test_preview_explains_t1_pending_sell_missing_quote_and_fees(make_env):
    lots = [
        close_fixtures._lot("available", 250),
        close_fixtures._lot("t1", 100, sellable_date="2026-09-23"),
        {**close_fixtures._lot("unquoted", 100), "instrument_id": SECOND},
    ]
    env = make_env(lots=lots, instruments=(close_fixtures.SYMBOL, SECOND))
    env.runtime.submit_manual_order(
        command_key="existing-sell-reservation", instrument_id=close_fixtures.SYMBOL,
        side="SELL", quantity=100, limit_price="9.05", policy_id=env.policy.policy_id,
        calendar_id=CALENDAR_ID,
    )
    before = env.ledger.snapshot()
    shown, _confirm_request = _preview(env, "partial-close-impact")
    rows = {row["instrument_id"]: row for row in shown["impact"]["items"]}
    available, missing = rows[close_fixtures.SYMBOL], rows[SECOND]
    assert available["held_quantity"] == 350
    assert available["sellable_quantity"] == 250
    assert available["reserved_quantity"] == 100
    assert available["planned_quantity"] == 150
    assert {"T1_NOT_SELLABLE", "RESERVED_BY_PENDING_SELL"}.issubset(available["reasons"])
    assert Decimal(available["estimated_fee_total"]) > 0
    assert available["estimated_fee_lines"]
    assert missing["planned_quantity"] == 0 and missing["children"] == []
    assert "MISSING_QUOTE" in missing["reasons"]
    assert missing["estimated_fee_total"] is None
    assert env.ledger.snapshot() == before


def test_emergency_stop_survives_confirmation_and_reopen(make_env):
    env = make_env()
    _shown, confirm = _preview(env, "emergency-close")
    env.scheduler.assert_emergency_stop("operator-emergency", "controlled operator stop")
    before = env.ledger.snapshot()
    try:
        refused = _confirm(env, confirm)
    except ApplicationRuntimeError as exc:
        assert "EMERGENCY" in exc.code
    else:
        assert refused["status"] not in {"SUBMITTED", "PARTIAL"}
        assert refused["operation_receipt"] is None
    assert env.ledger.snapshot() == before
    recovered, ledger, _store = _reopen(env)
    assert env.scheduler.emergency_stop_status()["active"] is True
    try:
        refused = recovered.confirm_close_available_preview(request=confirm)
    except ApplicationRuntimeError as exc:
        assert "EMERGENCY" in exc.code
    else:
        assert refused["status"] not in {"SUBMITTED", "PARTIAL"}
        assert refused["operation_receipt"] is None
    assert ledger.snapshot() == before
    assert env.scheduler.emergency_stop_status()["active"] is True


def test_legacy_plan_result_is_read_only_and_cannot_submit_without_preview(make_env):
    env = make_env()
    before = env.ledger.snapshot()
    key = "legacy-read-only-close"
    plan = build_plan(
        command_key=key, state=before, target_date=close_fixtures.TARGET,
        policy=env.policy, policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID,
        price_resolver=env.raw._price_resolver,
    )
    env.runtime._session_store.record_close_available_plan(
        command_key=key, plan=plan, ledger_state=before,
    )
    stored_before = env.runtime._session_store.load()
    result = env.runtime.read_close_available_result(command_key=key)
    assert result["read_only"] is True and result["requires_new_preview"] is True
    assert result["status"] == "NO_AVAILABLE"
    assert result["items"][0]["submitted_quantity"] == 0
    assert "CLOSE_AVAILABLE_CONFIRMATION_REQUIRED" in result["items"][0]["residual_reasons"]
    with pytest.raises(ApplicationRuntimeError, match="preview"):
        env.runtime.close_available(command_key=key, policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID)
    recovered, ledger, store = _reopen(env)
    assert recovered.read_close_available_result(command_key=key) == result
    assert store.load() == stored_before
    assert ledger.snapshot() == before


def test_same_preview_refresh_restores_original_token_after_one_child_commit(make_env, monkeypatch):
    env = make_env()
    key = "refresh-interrupted-close"
    original_request = _request(env, key)
    shown, confirm = _preview(env, key)
    original = env.runtime._session_store.record_control

    def lose_first_receipt(**kwargs):
        if kwargs["action"] == "MANUAL_ORDER":
            raise OSError("controlled interruption after first child commit")
        return original(**kwargs)

    with monkeypatch.context() as scope:
        scope.setattr(env.runtime._session_store, "record_control", lose_first_receipt)
        interrupted = _confirm(env, confirm)
    assert interrupted["status"] == "RECOVERY_REQUIRED", json.dumps(interrupted)
    first_ids = set(env.ledger.snapshot()["orders"])
    assert len(first_ids) == 1
    recovered, ledger, store = _reopen(env)
    after_reopen = ledger.snapshot()
    refreshed = recovered.preview_close_available(
        request=original_request, policy_id=env.policy.policy_id, calendar_id=CALENDAR_ID,
    )
    assert refreshed == shown
    assert ledger.snapshot() == after_reopen
    result = recovered.confirm_close_available_preview(request=confirm)
    assert result["status"] == "SUBMITTED", json.dumps(result)
    assert len(ledger.snapshot()["orders"]) == 2
    assert first_ids.issubset(ledger.snapshot()["orders"])
    assert result["operation_receipt"]["items"][0]["submitted_quantity"] == 200
    final_state = ledger.snapshot()
    historical = recovered.read_close_available_result(command_key=key)
    assert historical["read_only"] is True
    assert historical["items"][0]["submitted_quantity"] == 200
    assert ledger.snapshot() == final_state
    assert recovered.confirm_close_available_preview(request=confirm) == result
    assert ledger.snapshot() == final_state


def test_intervening_buy_after_partial_commit_requires_new_preview(make_env, monkeypatch):
    env = make_env()
    key = "foreign-buy-after-close-child"
    _shown, confirm = _preview(env, key)
    original = env.runtime._session_store.record_control

    def lose_first_receipt(**kwargs):
        if kwargs["action"] == "MANUAL_ORDER":
            raise OSError("controlled interruption after first close child")
        return original(**kwargs)

    with monkeypatch.context() as scope:
        scope.setattr(env.runtime._session_store, "record_control", lose_first_receipt)
        interrupted = _confirm(env, confirm)
    assert interrupted["status"] == "RECOVERY_REQUIRED", interrupted
    original_order_ids = set(env.ledger.snapshot()["orders"])
    assert len(original_order_ids) == 1
    first_id = next(iter(original_order_ids))

    recovered, ledger, store = _reopen(env)
    recovered_before = recovered.read_close_available_result(command_key=key)
    first_receipts = recovered_before["items"][0]["receipts"]
    assert len(first_receipts) == 1 and first_receipts[0]["order_id"] == first_id
    buy = recovered.submit_manual_order(
        command_key="unrelated-buy-after-close", instrument_id=close_fixtures.SYMBOL,
        side="BUY", quantity=100, limit_price="9.05", policy_id=env.policy.policy_id,
        calendar_id=CALENDAR_ID,
    )
    audit_fixtures._fill(
        (env.profile, env.lease, env.clock, env.policy, env.snapshots, ledger, recovered),
        buy["order_id"],
    )
    before_retry = ledger.snapshot()
    assert len(before_retry["lots"]) == 2
    assert before_retry["orders"][buy["order_id"]]["state"] == "FILLED"
    frozen_plan = store.load_close_available_plan(key)

    refused = recovered.confirm_close_available_preview(request=confirm)
    assert refused["status"] == "PARTIAL", json.dumps(refused)
    assert refused["requires_new_preview"] is True
    item = refused["operation_receipt"]["items"][0]
    assert item["receipts"] == first_receipts
    assert item["submitted_quantity"] == 100 and item["residual_quantity"] == 100
    assert item["initial_held_quantity"] == 200 and item["current_position_quantity"] == 300
    assert "CLOSE_AVAILABLE_PREVIEW_STALE" in item["residual_reasons"]
    assert ledger.snapshot() == before_retry
    assert len([order for order in before_retry["orders"].values() if order["terms"]["side"] == "SELL"]) == 1
    assert store.load_close_available_plan(key) == frozen_plan
    assert recovered.confirm_close_available_preview(request=confirm) == refused
    assert ledger.snapshot() == before_retry


def test_reopened_original_risk_store_and_new_gate_continue_partial_batch(make_env, monkeypatch):
    env = make_env()
    account_id = env.ledger.snapshot()["account_id"]
    risk_path = env.profile / "close-risk.sqlite3"

    def bind_risk(ledger, raw):
        policies = RiskPolicyStore(risk_path, profile_lease=env.lease)
        locks = RiskLockStore(risk_path, profile_lease=env.lease)
        gate = _PolicyBoundGate(
            PaperRiskGate(), policies, account_id, ledger=ledger, locks=locks,
            round_resolver=lambda _reading: "controlled-close-round",
        )
        raw.risk_gate, raw.risk_gate_required = gate, True
        ledger.require_risk_admission = True
        ledger.require_current_risk_policy = True
        ledger.risk_admission_validator = gate.validate_admission
        return policies, gate

    policies, first_gate = bind_risk(env.ledger, env.raw)
    prior = policies.read(account_id)
    saved = policies.save(
        account_id, prior["risk_policy_version"], {"rules": {"round_max_orders": 2}},
        confirmation="USER_INTENT",
    )
    _shown, confirm = _preview(env, "cold-risk-bound-close")
    original = env.runtime._session_store.record_control

    def lose_first_receipt(**kwargs):
        if kwargs["action"] == "MANUAL_ORDER":
            raise OSError("controlled interruption after risk-bound close child")
        return original(**kwargs)

    with monkeypatch.context() as scope:
        scope.setattr(env.runtime._session_store, "record_control", lose_first_receipt)
        interrupted = _confirm(env, confirm)
    assert interrupted["status"] == "RECOVERY_REQUIRED", json.dumps(interrupted)
    first_ids = set(env.ledger.snapshot()["orders"])
    assert len(first_ids) == 1

    recovered, ledger, _store = _reopen(env)
    raw = getattr(recovered._coordinator, "_coordinator", recovered._coordinator)
    reopened_policies, second_gate = bind_risk(ledger, raw)
    assert second_gate is not first_gate and reopened_policies is not policies
    assert second_gate._gate is not first_gate._gate
    assert reopened_policies.read(account_id) == policies.read(account_id)
    result = recovered.confirm_close_available_preview(request=confirm)
    assert result["status"] == "SUBMITTED", json.dumps(result)
    state = ledger.snapshot()
    assert len(state["orders"]) == 2 and first_ids.issubset(state["orders"])
    for order in state["orders"].values():
        assert order["risk_admission"]["risk_policy_version"] == saved["risk_policy_version"]
        assert order["risk_admission"]["round_key"] == "controlled-close-round"
    assert ledger.quota_view("controlled-close-round")["orders_used"] == 2
    assert recovered.confirm_close_available_preview(request=confirm) == result
    assert ledger.snapshot() == state
