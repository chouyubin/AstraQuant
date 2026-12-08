import hashlib
from datetime import datetime

import pytest

from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease


TARGET = "2026-09-15"
INSTRUMENT = "CN.SH.600519"
POLICY_ID = "paper@manual-preview/1"
CALENDAR_ID = "calendar@manual-preview/1"
PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


class FixedClock:
    value = f"{TARGET}T10:00:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


class QuoteProvider:
    provider_id = "test-manual-preview-quotes@1"

    def __init__(self, rows):
        self.rows = tuple(rows)
        self.calls = 0

    def fetch_intraday(self, symbols, **kwargs):
        self.calls += 1
        return self.rows


class VersionedRiskGate:
    def __init__(self):
        self.version = "risk@1"

    def policy_version(self):
        return self.version

    def evaluate(self, request):
        return {"allowed": True}


@pytest.fixture
def manual_env(tmp_path):
    lease = ProfileLease.acquire(tmp_path)
    policy = paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{TARGET}T00:00:00+08:00",
        instruments=(INSTRUMENT,),
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3",
        policies={POLICY_ID: policy},
        calendars={CALENDAR_ID: (TARGET,)},
        profile_lease=lease,
        clock=FixedClock(),
    )
    ledger.initialize("paper-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "bind-policy", 0, policy=policy,
        calendar_id=CALENDAR_ID, calendar_days=(TARGET,),
    )
    ledger.control("resume", bound["version"], "resume")
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=lease,
    )
    try:
        yield tmp_path, lease, ledger, coordinator, policy
    finally:
        lease.close()


def preview_request(ledger, command_key, operation="SUBMIT", **fields):
    return {
        "schema": PREVIEW_SCHEMA,
        "command_key": command_key,
        "operation": operation,
        "account_id": ledger.snapshot()["account_id"],
        "expected_ledger_version": ledger.snapshot()["version"],
        **fields,
    }


def preview(coordinator, ledger, request, *, cancellation_owner=None):
    return coordinator.preview_manual_order(
        request=request,
        account_id=request["account_id"],
        expected_ledger_version=request["expected_ledger_version"],
        target_date=TARGET,
        policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
        cancellation_owner=cancellation_owner,
    )


def confirm_request(response, command_key=None):
    return {
        "schema": CONFIRM_SCHEMA,
        "command_key": command_key or response["_command_key"],
        "preview_id": response["preview_id"],
        "preview_digest": response["preview_digest"],
        "expected_account_id": response["account_id"],
        "expected_ledger_version": response["ledger_version"],
    }


def quote_row(event_time, price):
    return {
        "instrument_id": INSTRUMENT,
        "symbol": "600519.SH",
        "event_time": f"{TARGET}T{event_time}+08:00",
        "open": price,
        "high": price,
        "low": price,
        "close": price,
        "volume": 1000,
        "amount": float(price) * 1000,
        "source": QuoteProvider.provider_id,
    }


def quoted_coordinator(manual_env, rows):
    root, lease, ledger, _, _ = manual_env
    provider = QuoteProvider(rows)
    owner = ObservedPaperMarketData(
        ("600519.SH",), ledger.clock, provider_factories=(),
    )
    owner.provider = provider
    coordinator = PaperCoordinator(
        ledger, root / "jobs.sqlite3", profile_lease=lease,
        price_resolver=owner.price_for,
    )
    return coordinator, owner, provider


def session_runtime(manual_env):
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.paper_session import PaperSessionStore
    from aq_next.runtime import ApplicationRuntime

    root, lease, ledger, coordinator, _policy = manual_env
    coordinator.initialize_storage()
    snapshots = SnapshotStore(root / "imports", profile_lease=lease)
    session = PaperSessionStore.create(
        root,
        profile_lease=lease,
        ledger_state=ledger.snapshot(),
        strategy_version="manual-preview-session-test@1",
        configuration_digest="c" * 64,
        jobs_path=coordinator.jobs_path,
    )
    runtime = ApplicationRuntime(
        profile_dir=root,
        snapshot_store=snapshots,
        budget_client=None,
        ledger=ledger,
        coordinator=coordinator,
        strategy_version="manual-preview-session-test@1",
        research_clock=lambda: ledger.clock().upper,
        session_store=session,
    )
    return runtime, session


def test_manual_confirm_anchors_then_records_one_session_handle(manual_env, monkeypatch):
    from aq_next.paper_session import _digest as session_digest
    from aq_next.persistence.ledger import anchor_state

    runtime, session = session_runtime(manual_env)
    ledger = runtime._ledger
    command_key = "manual-session-confirm-once"
    request = preview_request(
        ledger, command_key, instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05",
    )
    shown = runtime.preview_manual_order(
        request=request, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    assert shown["status"] == "PREVIEW_READY"
    confirmation = confirm_request(shown, command_key)

    original_record_control = session.record_control
    provisional_at_record = []
    record_calls = []

    def observe_record_control(**kwargs):
        state = ledger.snapshot()
        expected = (state["version"], session_digest(anchor_state(state)))
        provisional_at_record.append(session.provisional_ledger_anchor())
        record_calls.append(kwargs["control_key"])
        assert provisional_at_record[-1] == expected
        return original_record_control(**kwargs)

    monkeypatch.setattr(session, "record_control", observe_record_control)
    accepted = runtime.confirm_manual_order_preview(request=confirmation)
    assert accepted["status"] == "ACCEPTED"
    assert provisional_at_record
    assert record_calls == [command_key]
    assert session.provisional_ledger_anchor() is None
    _meta, rows = session.load()
    handle_key = "control:MANUAL_ORDER:" + command_key
    assert [row[0] for row in rows].count(handle_key) == 1

    replay = runtime.confirm_manual_order_preview(request=confirmation)
    assert replay == accepted
    assert record_calls == [command_key]
    _meta, replay_rows = session.load()
    assert [row[0] for row in replay_rows].count(handle_key) == 1


@pytest.mark.parametrize("tamper_provisional", [False, True], ids=["exact-pending", "forged-anchor"])
def test_manual_pending_durability_anchor_is_exact_and_blocks_new_command(
    manual_env, monkeypatch, tamper_provisional,
):
    import hashlib
    import json

    from aq_next.paper_session import _digest as session_digest
    from aq_next.persistence.ledger import anchor_state
    from aq_next.runtime import ApplicationRuntimeError, _LeaseFencedCoordinator

    runtime, session = session_runtime(manual_env)
    ledger = runtime._ledger
    coordinator = runtime._coordinator._coordinator
    command_key = "manual-session-pending-" + ("forged" if tamper_provisional else "exact")
    request = preview_request(
        ledger, command_key, instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05",
    )
    ledger_key = "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()

    original_fault = ledger.fault
    original_validator = ledger._validate_pending_durability_commit_proof
    pending_seen = []
    captured_proofs = []
    foreign_command_probe_results = []
    fault_stages = []
    armed = False
    raw_confirm_dtos = []
    fenced = runtime._coordinator
    assert type(fenced) is _LeaseFencedCoordinator

    original_confirm = coordinator.confirm_manual_order_preview

    def capture_confirm_dto(*args, **kwargs):
        result = original_confirm(*args, **kwargs)
        if isinstance(result, dict):
            raw_confirm_dtos.append(dict(result))
        return result

    monkeypatch.setattr(coordinator, "confirm_manual_order_preview", capture_confirm_dto)

    def capture_pending_proof(proof, *, stage):
        result = original_validator(proof, stage=stage)
        if stage == "PENDING":
            captured_proofs.append(proof)
        return result

    monkeypatch.setattr(
        ledger, "_validate_pending_durability_commit_proof", capture_pending_proof,
    )

    def fail_second_durability_commit(stage):
        if not armed:
            return original_fault(stage)
        fault_stages.append(stage)
        if stage == "before_commit":
            state = ledger.snapshot()
            pending_changes = state.get("pending_changes")
            if (type(pending_changes) is dict
                    and pending_changes.get("key") == ledger_key
                    and ledger_key in state.get("timing_pending", ())):
                receipt = ledger.command_receipt(ledger_key)
                assert receipt["status"] == "PENDING"
                assert receipt["result"]["timing_status"] == "PENDING_DURABILITY_CHECK"
                assert captured_proofs
                proof = captured_proofs[-1]
                observer = ledger._pending_durability_observer_local.current
                assert observer["active"] is True
                assert observer["accepted_pending_proof"] is proof
                assert proof._active is False
                foreign_command_probe_results.append(
                    fenced._retain_exact_pending_manual_anchor(
                        proof,
                        expected_command_key=ledger_key + "-foreign",
                        session_anchor=proof._before_anchor,
                        previous_provisional=None,
                    )
                )
                if tamper_provisional:
                    forged = dict(state)
                    forged["cash"] = "999999999.00"
                    session.note_provisional_ledger_state(forged)
                pending_seen.append({
                    "stage": stage,
                    "command_key": pending_changes["key"],
                    "timing_pending": list(state.get("timing_pending", ())),
                    "receipt_status": receipt["status"],
                    "receipt_timing_status": receipt["result"]["timing_status"],
                })
                raise LedgerError("CONTROLLED_SECOND_DURABILITY_FAILURE")
        return original_fault(stage)

    ledger.fault = fail_second_durability_commit
    shown = runtime.preview_manual_order(
        request=request, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    assert shown["status"] == "PREVIEW_READY"
    confirmation = confirm_request(shown, command_key)
    armed = True
    confirm_dto = None
    confirm_error = None
    try:
        confirm_dto = runtime.confirm_manual_order_preview(request=confirmation)
    except Exception as exc:
        confirm_error = exc
    print("MANUAL_PENDING_CONFIRM_DIAGNOSTIC " + json.dumps({
        "confirm_dto": confirm_dto,
        "raw_coordinator_confirm_dtos": raw_confirm_dtos,
        "confirm_error_type": type(confirm_error).__name__ if confirm_error is not None else None,
        "confirm_error_code": (
            confirm_error.code if type(getattr(confirm_error, "code", None)) is str else None
        ),
        "pending_seen": pending_seen,
        "foreign_command_probe_results": foreign_command_probe_results,
        "fault_stages": fault_stages,
    }, sort_keys=True, default=str), flush=True)
    assert confirm_error is not None and isinstance(confirm_error, ApplicationRuntimeError), {
        "confirm_dto": confirm_dto,
        "raw_coordinator_confirm_dtos": raw_confirm_dtos,
        "confirm_error_type": type(confirm_error).__name__ if confirm_error is not None else None,
        "confirm_error_code": (
            confirm_error.code if type(getattr(confirm_error, "code", None)) is str else None
        ),
        "pending_seen": pending_seen,
        "foreign_command_probe_results": foreign_command_probe_results,
        "fault_stages": fault_stages,
    }
    assert len(pending_seen) == 1
    assert foreign_command_probe_results == [False]
    receipt = ledger.command_receipt(ledger_key)
    assert receipt["status"] == "PENDING"
    assert receipt["result"]["timing_status"] == "PENDING_DURABILITY_CHECK"
    state = ledger.snapshot()
    assert state.get("pending_changes", {}).get("key") == ledger_key
    assert ledger_key in state.get("timing_pending", ())
    assert state["version"] == shown["ledger_version"] + 1
    _meta, rows = session.load()
    assert "control:MANUAL_ORDER:" + command_key not in {row[0] for row in rows}

    if tamper_provisional:
        assert session.provisional_ledger_anchor() is None
        with pytest.raises(ApplicationRuntimeError) as read_error:
            runtime.read_ledger()
        assert read_error.value.code == "PAPER_SESSION_LEDGER_DIVERGED"
        assert ledger.snapshot()["version"] == state["version"]
        return

    expected_anchor = (state["version"], session_digest(anchor_state(state)))
    assert session.provisional_ledger_anchor() == expected_anchor
    assert runtime.read_ledger()["version"] == state["version"]
    with pytest.raises(LedgerError) as blocked:
        ledger.control("manual-pending-followup", state["version"], "pause")
    assert blocked.value.code == "RECOVERY_TIMING_UNVERIFIED"
    assert ledger.snapshot()["version"] == state["version"]

    assert type(fenced) is _LeaseFencedCoordinator
    assert captured_proofs
    assert session.provisional_ledger_anchor() == expected_anchor


def test_submit_preview_is_read_only_continuous_and_confirm_is_single_use(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    before = ledger.snapshot()
    request = preview_request(
        ledger, "preview-submit-1", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05", phase_id="CONTINUOUS",
    )

    shown = preview(coordinator, ledger, request)

    assert shown["status"] == "PREVIEW_READY"
    assert shown["confirmable"] is True
    assert shown["proposed_terms"]["execution_phase"] == "CONTINUOUS"
    assert ledger.snapshot() == before
    assert coordinator.preview_manual_order(
        request=request, account_id=request["account_id"],
        expected_ledger_version=request["expected_ledger_version"],
        target_date=TARGET, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    ) == shown
    assert ledger.snapshot() == before

    # Legacy direct submission under the same command key cannot consume the
    # frozen order plan without the exact preview-issued capability.
    with pytest.raises(LedgerError, match="MANUAL_ORDER_PREVIEW_CONFIRMATION_REQUIRED"):
        coordinator.submit_manual_order(
            command_key=request["command_key"], instrument_id=INSTRUMENT,
            side="BUY", quantity=100, limit_price="9.05", phase_id=None,
            target_date=TARGET, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        )
    assert ledger.snapshot() == before

    confirm = confirm_request(shown, request["command_key"])
    result = coordinator.confirm_manual_order_preview(request=confirm)
    assert result["status"] == "ACCEPTED"
    assert result["operation_receipt"]["order_id"] in ledger.snapshot()["orders"]
    accepted = ledger.snapshot()["orders"][result["operation_receipt"]["order_id"]]
    assert accepted["terms"].get("phase_id") is None
    assert coordinator.confirm_manual_order_preview(request=confirm) == result

    with pytest.raises(LedgerError, match="MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT"):
        coordinator.confirm_manual_order_preview(
            request={**confirm, "expected_ledger_version": confirm["expected_ledger_version"] + 1}
        )


def test_preview_issuance_starts_after_final_scope_and_replay_does_not_renew(manual_env):
    from contextlib import contextmanager

    from aq_next.persistence.ledger import canonical

    _, _, ledger, coordinator, _ = manual_env
    clock = ledger.clock
    request = preview_request(
        ledger, "preview-issued-after-recheck", instrument_id=INSTRUMENT,
        side="BUY", quantity=100, limit_price="9.05",
    )
    before = ledger.snapshot()
    rechecks = []
    scopes = []

    def recheck():
        rechecks.append(clock.value)

    @contextmanager
    def plan_scope():
        scopes.append(True)
        if len(scopes) == 2:
            # The issue reading must be taken after the final scope has opened.
            clock.value = f"{TARGET}T10:01:54+08:00"
        yield

    def call_preview():
        return coordinator.preview_manual_order(
            request=request,
            account_id=request["account_id"],
            expected_ledger_version=request["expected_ledger_version"],
            target_date=TARGET, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
            preview_recheck=recheck, preview_plan_scope=plan_scope,
        )

    shown = call_preview()
    assert shown["status"] == "PREVIEW_READY", shown
    assert len(rechecks) == 2 and len(scopes) == 2
    _stored_request, record = coordinator._manual_preview_record(request["command_key"])
    issuance = record["preview_issuance"]
    assert shown["evidence"]["trusted_clock"]["upper"] == f"{TARGET}T10:00:00+08:00"
    assert issuance["upper"] == f"{TARGET}T10:01:54+08:00"
    assert record["preview_hard_expires_at"] == f"{TARGET}T10:05:00+08:00"
    assert shown["expires_at"] == f"{TARGET}T10:03:54+08:00"
    material = record["preview_digest_material"]
    assert material["preview_issuance"] == issuance
    assert material["preview_hard_expires_at"] == record["preview_hard_expires_at"]
    assert material["response"] == {**shown, "preview_digest": None}
    assert hashlib.sha256(canonical(material).encode("utf-8")).hexdigest() == shown["preview_digest"]
    assert ledger.snapshot() == before

    clock.value = f"{TARGET}T10:03:00+08:00"
    assert call_preview() == shown
    assert len(rechecks) == 2 and len(scopes) == 2

    clock.value = shown["expires_at"]
    before_expired_confirm = ledger.snapshot()
    expired = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )
    assert expired["status"] == "EXPIRED", expired
    assert expired["operation_receipt"] is None
    assert ledger.snapshot() == before_expired_confirm


def test_preview_issuance_remains_capped_by_order_terms_expiry(manual_env):
    from contextlib import contextmanager

    _, _, ledger, coordinator, _ = manual_env
    clock = ledger.clock
    request = preview_request(
        ledger, "preview-issued-before-order-expiry", instrument_id=INSTRUMENT,
        side="BUY", quantity=100, limit_price="9.05",
    )
    before = ledger.snapshot()
    rechecks = []
    scopes = []

    def recheck():
        rechecks.append(clock.value)

    @contextmanager
    def plan_scope():
        scopes.append(True)
        if len(scopes) == 2:
            clock.value = f"{TARGET}T10:04:59+08:00"
        yield

    shown = coordinator.preview_manual_order(
        request=request,
        account_id=request["account_id"],
        expected_ledger_version=request["expected_ledger_version"],
        target_date=TARGET, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        preview_recheck=recheck, preview_plan_scope=plan_scope,
    )
    assert shown["status"] == "PREVIEW_READY", shown
    assert len(rechecks) == 2 and len(scopes) == 2
    _stored_request, record = coordinator._manual_preview_record(request["command_key"])
    order_expiry = record["owner_plan"]["terms"]["expires_at"]
    assert order_expiry == f"{TARGET}T10:05:00+08:00"
    assert record["source_reference"] is None
    assert record["preview_hard_expires_at"] == order_expiry
    assert shown["expires_at"] == order_expiry
    assert ledger.snapshot() == before

    clock.value = order_expiry
    before_expired_confirm = ledger.snapshot()
    expired = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )
    assert expired["status"] == "EXPIRED", expired
    assert expired["operation_receipt"] is None
    assert ledger.snapshot() == before_expired_confirm


def test_preview_and_confirm_each_reject_changed_same_phase_body(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    request = preview_request(
        ledger, "preview-conflict", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05",
    )
    shown = preview(coordinator, ledger, request)
    changed = {**request, "quantity": 200}
    with pytest.raises(LedgerError, match="MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT"):
        preview(coordinator, ledger, changed)

    confirm = confirm_request(shown, request["command_key"])
    coordinator.confirm_manual_order_preview(request=confirm)
    with pytest.raises(LedgerError, match="MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT"):
        coordinator.confirm_manual_order_preview(
            request={**confirm, "preview_digest": "changed-digest"}
        )


def test_cancel_preview_needs_no_quote_owner_and_confirms_exact_order(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    seed = coordinator.submit_manual_order(
        command_key="cancel-seed", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05", target_date=TARGET,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    order_id = seed["order_id"]
    ledger.control("pause-before-cancel-preview", ledger.snapshot()["version"], "pause")
    request = preview_request(
        ledger, "preview-cancel-1", operation="CANCEL", order_id=order_id,
    )

    shown = preview(coordinator, ledger, request)

    assert shown["status"] == "PREVIEW_READY", shown
    assert shown["impact"]["estimated_fee_total"] == "0.00"
    assert shown["impact"]["reservation_delta"]["cash"] != "0.00"
    assert coordinator._price_resolver is None
    result = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )
    assert result["status"] == "CANCELLED"
    assert ledger.snapshot()["orders"][order_id]["state"] == "CANCELLED"


def test_confirm_preserves_not_ready_preview_status(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    ledger.policies.pop(POLICY_ID)
    request = preview_request(
        ledger, "preview-owner-missing", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05",
    )
    shown = preview(coordinator, ledger, request)
    assert shown["status"] == "NOT_READY"

    result = coordinator.confirm_manual_order_preview(request={
        "schema": CONFIRM_SCHEMA,
        "command_key": request["command_key"],
        "preview_id": "unissued-preview",
        "preview_digest": "unissued-digest",
        "expected_account_id": request["account_id"],
        "expected_ledger_version": request["expected_ledger_version"],
    })

    assert result["status"] == "NOT_READY"
    assert result["operation_receipt"] is None


def test_replace_preview_binds_old_order_and_new_terms(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    seed = coordinator.submit_manual_order(
        command_key="replace-seed", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05", target_date=TARGET,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    old_id = seed["order_id"]
    request = preview_request(
        ledger, "preview-replace-1", operation="REPLACE", order_id=old_id,
        quantity=100, limit_price="9.10",
    )
    shown = preview(coordinator, ledger, request)

    assert shown["status"] == "PREVIEW_READY", shown
    assert shown["original_terms"]["quantity"] == 100
    assert shown["proposed_terms"]["quantity"] == 100
    result = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )
    assert result["status"] == "REPLACED"
    state = ledger.snapshot()
    assert state["orders"][old_id]["state"] == "REPLACED"
    new = state["orders"][result["operation_receipt"]["order_id"]]
    assert new["terms"]["quantity"] == 100
    assert new["terms"]["limit_price"] == "9.10"


def test_confirm_refuses_stale_ledger_version_without_order_mutation(manual_env):
    _, _, ledger, coordinator, _ = manual_env
    request = preview_request(
        ledger, "preview-stale", instrument_id=INSTRUMENT, side="BUY",
        quantity=100, limit_price="9.05",
    )
    shown = preview(coordinator, ledger, request)
    ledger.control("pause-after-preview", ledger.snapshot()["version"], "pause")
    before = ledger.snapshot()

    result = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )

    assert result["status"] == "STALE"
    assert result["operation_receipt"] is None
    assert ledger.snapshot() == before


def test_auto_quote_confirm_keeps_original_quote_when_newer_row_appears(manual_env):
    _, _, ledger, _, _ = manual_env
    original = quote_row("09:59:00", "9.05")
    later = quote_row("09:59:30", "9.07")
    coordinator, _owner, provider = quoted_coordinator(manual_env, [original])
    request = preview_request(
        ledger, "preview-original-quote", instrument_id=INSTRUMENT,
        side="BUY", quantity=100,
    )
    shown = preview(coordinator, ledger, request)

    assert shown["status"] == "PREVIEW_READY"
    assert shown["evidence"]["quote_source"]["price"] == "9.05"
    frozen_limit = shown["proposed_terms"]["limit_price"]
    assert frozen_limit == "9.10"
    provider.rows = (original, later)

    confirmed = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )

    assert confirmed["status"] == "ACCEPTED"
    order = ledger.snapshot()["orders"][confirmed["operation_receipt"]["order_id"]]
    assert order["terms"]["limit_price"] == frozen_limit
    assert provider.calls == 2  # preview acquisition plus exact-row revalidation
    assert coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    ) == confirmed


def test_auto_quote_confirm_invalidates_when_original_source_row_disappears(manual_env):
    _, _, ledger, _, _ = manual_env
    original = quote_row("09:59:00", "9.05")
    replacement = quote_row("09:59:30", "9.50")
    coordinator, _owner, provider = quoted_coordinator(manual_env, [original])
    request = preview_request(
        ledger, "preview-source-invalidated", instrument_id=INSTRUMENT,
        side="BUY", quantity=100,
    )
    shown = preview(coordinator, ledger, request)
    assert shown["status"] == "PREVIEW_READY"
    before = ledger.snapshot()
    provider.rows = (replacement,)

    result = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )

    assert result["status"] == "INVALIDATED"
    assert result["operation_receipt"] is None
    assert ledger.snapshot() == before


def test_confirm_invalidates_if_risk_policy_version_changes(manual_env):
    root, lease, ledger, _, _ = manual_env
    gate = VersionedRiskGate()
    coordinator = PaperCoordinator(
        ledger, root / "jobs.sqlite3", profile_lease=lease, risk_gate=gate,
    )
    request = preview_request(
        ledger, "preview-risk-version", instrument_id=INSTRUMENT,
        side="BUY", quantity=100, limit_price="9.05",
    )
    shown = preview(coordinator, ledger, request)
    assert shown["status"] == "PREVIEW_READY"
    before = ledger.snapshot()
    gate.version = "risk@2"

    result = coordinator.confirm_manual_order_preview(
        request=confirm_request(shown, request["command_key"]),
    )

    assert result["status"] == "INVALIDATED"
    assert result["operation_receipt"] is None
    assert ledger.snapshot() == before
