from datetime import datetime
import hashlib

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease


TARGET = "2026-09-15"
INSTRUMENT = "CN.SH.600519"
POLICY_ID = "paper@manual-preview-recovery/1"
CALENDAR_ID = "calendar@manual-preview-recovery/1"
PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


class FixedClock:
    def __call__(self):
        point = datetime.fromisoformat(f"{TARGET}T10:00:00+08:00")
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def build_ledger(root, lease):
    policy = paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{TARGET}T00:00:00+08:00",
        instruments=(INSTRUMENT,),
    )
    return policy, PaperLedgerStore(
        root / "paper.sqlite3",
        policies={POLICY_ID: policy},
        calendars={CALENDAR_ID: (TARGET,)},
        profile_lease=lease,
        clock=FixedClock(),
    )


def test_confirm_recovery_returns_exact_committed_receipt_after_reopen(tmp_path, monkeypatch):
    lease = ProfileLease.acquire(tmp_path)
    policy, ledger = build_ledger(tmp_path, lease)
    ledger.initialize("paper-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "bind-policy", 0, policy=policy,
        calendar_id=CALENDAR_ID, calendar_days=(TARGET,),
    )
    ledger.control("resume", bound["version"], "resume")
    jobs_path = tmp_path / "jobs.sqlite3"
    coordinator = PaperCoordinator(ledger, jobs_path, profile_lease=lease)
    command_key = "recover-preview-submit"
    preview_request = {
        "schema": PREVIEW_SCHEMA,
        "command_key": command_key,
        "operation": "SUBMIT",
        "account_id": ledger.snapshot()["account_id"],
        "expected_ledger_version": ledger.snapshot()["version"],
        "instrument_id": INSTRUMENT,
        "side": "BUY",
        "quantity": 100,
        "limit_price": "9.05",
    }
    shown = coordinator.preview_manual_order(
        request=preview_request,
        account_id=preview_request["account_id"],
        expected_ledger_version=preview_request["expected_ledger_version"],
        target_date=TARGET,
        policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    confirm_request = {
        "schema": CONFIRM_SCHEMA,
        "command_key": command_key,
        "preview_id": shown["preview_id"],
        "preview_digest": shown["preview_digest"],
        "expected_account_id": shown["account_id"],
        "expected_ledger_version": shown["ledger_version"],
    }
    original_submit = coordinator.submit_manual_order

    def commit_then_interrupt(**kwargs):
        original_submit(**kwargs)
        raise RuntimeError("simulated process interruption after Ledger commit")

    monkeypatch.setattr(coordinator, "submit_manual_order", commit_then_interrupt)
    interrupted = coordinator.confirm_manual_order_preview(request=confirm_request)
    assert interrupted["status"] == "UNKNOWN"
    assert interrupted["operation_receipt"] is None
    command_id = "manual-" + hashlib.sha256(command_key.encode()).hexdigest()
    durable = ledger.command_receipt(command_id)
    assert durable["status"] == "COMMITTED"
    expected_receipt = durable["result"]

    lease.close()
    recovered_lease = ProfileLease.acquire(tmp_path)
    try:
        recovered_policy, recovered_ledger = build_ledger(tmp_path, recovered_lease)
        recovered_coordinator = PaperCoordinator(
            recovered_ledger, jobs_path, profile_lease=recovered_lease,
        )

        recovered = recovered_coordinator.confirm_manual_order_preview(request=confirm_request)

        assert recovered["status"] == "ACCEPTED", recovered
        assert recovered["operation_receipt"] == expected_receipt
        assert recovered_ledger.snapshot()["orders"][expected_receipt["order_id"]]["terms"]["quantity"] == 100
        assert recovered_coordinator.confirm_manual_order_preview(request=confirm_request) == recovered
    finally:
        recovered_lease.close()
