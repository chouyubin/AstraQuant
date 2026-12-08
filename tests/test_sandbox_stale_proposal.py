from concurrent.futures import ThreadPoolExecutor

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.workbench import Workbench


@pytest.fixture
def proposal_case(tmp_path):
    workbench = Workbench.__new__(Workbench)
    workbench.root = tmp_path
    sandbox = LocalSandboxStore(tmp_path, "proposal-test")
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    proposal = {
        "proposal_id": "PROP-A", "status": "PENDING", "symbol": "002023.SZ",
        "side": "BUY", "quantity": 100, "limit_price": "8.00",
        "reference_price": "8.00", "confidence": 0.1,
    }
    team.record_run({"symbol": proposal["symbol"]}, proposal=proposal)

    def decide(**body):
        return workbench._decide_local_sandbox_proposal({"proposal_id": "PROP-A", **body}, sandbox, team)

    return sandbox, team, decide


@pytest.mark.parametrize("stop", ["pause", "disable"])
def test_proposal_requires_explicit_account_resume(proposal_case, stop):
    sandbox, team, decide = proposal_case
    before = getattr(sandbox, stop)()
    with pytest.raises(LocalSandboxError) as caught:
        decide()
    assert caught.value.code == "SANDBOX_NOT_ACTIVE"
    assert sandbox.status() == before
    assert team.get_proposal("PROP-A")["status"] == "PENDING"
    assert decide(decision="DISMISS")["status"] == "DISMISSED"


def test_proposal_uses_current_circuit_and_preserves_manual_confirmation(proposal_case):
    sandbox, team, decide = proposal_case
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO", "max_daily_auto_trades": 1}})
    team.record_run({}, auto_executed=True)
    day = sandbox.status()["sandbox_day"]
    team.evaluate_circuit(day, "100000")
    assert team.evaluate_circuit(day, "80000")["tripped"]
    with pytest.raises(LocalSandboxError) as caught:
        decide()
    assert caught.value.code == "SANDBOX_AUTOPILOT_CIRCUIT_TRIPPED"
    assert sandbox.status()["orders"] == []
    team.reset_circuit(day, sandbox.status()["total_equity"])
    result = decide()
    assert result["status"] == "PENDING"
    assert result["proposal"]["status"] == "SUBMITTED"
    assert not sandbox.status()["fills"]


@pytest.mark.parametrize(("edits", "code"), [
    ({"quantity": 200}, "SANDBOX_PROPOSAL_SINGLE_ORDER_LIMIT"),
    ({"limit_price": "16.00"}, "SANDBOX_PROPOSAL_SINGLE_ORDER_LIMIT"),
    ({"quantity": 100.5}, "SANDBOX_QUANTITY_INVALID"),
])
def test_proposal_rechecks_current_single_order_limit_and_edited_terms(proposal_case, edits, code):
    sandbox, team, decide = proposal_case
    team.update_config({"autopilot": {"max_single_order_amount": 1000}})
    with pytest.raises(LocalSandboxError) as caught:
        decide(**edits)
    assert caught.value.code == code
    assert sandbox.status()["orders"] == []
    assert team.get_proposal("PROP-A")["status"] == "PENDING"
    assert decide()["order"]["quantity"] == 100


def test_proposal_rechecks_position_limit_including_pending_buys(proposal_case):
    sandbox, team, decide = proposal_case
    sandbox.submit_order({
        "symbol": "002023.SZ", "side": "BUY", "quantity": 1100, "limit_price": "9.00",
        "execution_mode": "PENDING_LIMIT",
    })
    team.update_config({"autopilot": {"max_position_pct": 10}})
    with pytest.raises(LocalSandboxError) as caught:
        decide()
    assert caught.value.code == "SANDBOX_PROPOSAL_POSITION_LIMIT"
    assert len(sandbox.status()["orders"]) == 1


def test_concurrent_approvals_with_new_client_keys_cannot_duplicate_order(proposal_case):
    sandbox, _, decide = proposal_case

    def approve(key):
        try:
            return decide(command_key=key)["status"]
        except LocalSandboxError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = set(executor.map(approve, ["approve-1", "approve-2"]))
    assert outcomes == {"PENDING", "SANDBOX_PROPOSAL_ALREADY_RESOLVED"}
    assert len(sandbox.status()["orders"]) == 1


def test_retry_after_ledger_write_recovers_original_order(proposal_case, monkeypatch):
    sandbox, team, decide = proposal_case
    original = SandboxMultiAgentStore.resolve_proposal

    def fail_save(*args, **kwargs):
        raise OSError("team proposal save unavailable")

    monkeypatch.setattr(SandboxMultiAgentStore, "resolve_proposal", fail_save)
    with pytest.raises(OSError, match="team proposal save unavailable"):
        decide(command_key="first")
    order_id = sandbox.status()["orders"][0]["order_id"]
    monkeypatch.setattr(SandboxMultiAgentStore, "resolve_proposal", original)
    team.update_config({"autopilot": {"max_single_order_amount": 100}})
    with pytest.raises(LocalSandboxError) as conflict:
        decide(command_key="second", quantity=200)
    assert conflict.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"
    assert decide(command_key="second")["order"]["order_id"] == order_id
    assert len(sandbox.status()["orders"]) == 1
