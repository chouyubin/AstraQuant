"""CONTROLLED aggregate-preview risk identity; real policy store and Lease."""
import pytest

from aq_next.execution.close_available_preview import _execution_binding
from aq_next.execution.paper_risk_gate import PaperRiskGate
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_partial_coordinator_v6 import _isolated_test_lease, _open


def _bound(tmp_path):
    _policy, ledger, coordinator, _clock, *_ = _open(tmp_path)
    store = RiskPolicyStore(tmp_path / "preview-risk.sqlite3", profile_lease=ledger.profile_lease)
    account = ledger.snapshot()["account_id"]
    store.save(account, store.read(account)["risk_policy_version"],
               {"rules": {"max_position_lots": 4}}, confirmation="USER_INTENT")
    coordinator.risk_gate = _PolicyBoundGate(PaperRiskGate(), store, account, ledger=ledger)
    return ledger, coordinator, store, account


def test_original_policy_store_and_new_gate_keep_the_same_persistent_binding(tmp_path):
    ledger, coordinator, store, account = _bound(tmp_path)
    previous_gate = coordinator.risk_gate
    before = _execution_binding(coordinator)
    reopened = RiskPolicyStore(store.path, profile_lease=ledger.profile_lease)
    coordinator.risk_gate = _PolicyBoundGate(PaperRiskGate(), reopened, account, ledger=ledger)

    assert coordinator.risk_gate is not previous_gate
    assert coordinator.risk_gate._gate is not previous_gate._gate
    assert reopened is not store
    assert reopened.read(account) == store.read(account)
    assert _execution_binding(coordinator) == before


def test_saved_policy_change_invalidates_the_binding_without_replacing_the_gate(tmp_path):
    _ledger, coordinator, store, account = _bound(tmp_path)
    before = _execution_binding(coordinator)
    previous = store.read(account)
    changed = store.save(account, previous["risk_policy_version"],
                         {"rules": {"max_position_lots": 5}}, confirmation="USER_INTENT")

    assert changed["risk_policy_version"] == previous["risk_policy_version"] + 1
    assert _execution_binding(coordinator) != before


def test_real_risk_store_owned_by_another_lease_is_rejected(tmp_path):
    ledger, coordinator, _store, account = _bound(tmp_path)
    # Another real profile owner is used; no financial gate is mocked.
    other_root = tmp_path.parent / (tmp_path.name + "-other-profile")
    other_lease = ProfileLease.acquire(other_root)
    try:
        other_store = RiskPolicyStore(other_root / "preview-risk.sqlite3", profile_lease=other_lease)
        coordinator.risk_gate = _PolicyBoundGate(PaperRiskGate(), other_store, account, ledger=ledger)
        with pytest.raises(LedgerError, match="MANUAL_ORDER_PREVIEW_INVALIDATED"):
            _execution_binding(coordinator)
    finally:
        other_lease.close()
