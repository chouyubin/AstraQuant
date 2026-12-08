"""Read-only bootstrap totals must agree with the ledger after restart."""
import pytest

from aq_next.paper_account import PaperAccountError, _summary


def state():
    return {"cash": "100000.00", "orders": {
        "open": {"state": "ACCEPTED", "reserved_cash": "910.01", "terms": {"side": "BUY"}},
        "waiting": {"state": "AWAITING_EVIDENCE", "reserved_cash": "12.34", "terms": {"side": "BUY"}},
        "done": {"state": "CANCELLED", "reserved_cash": "0.00", "terms": {"side": "BUY"}},
    }, "lots": [], "hard_lock": False, "read_enabled": True}


def test_bootstrap_available_cash_keeps_unresolved_order_reservations():
    original = state()
    result = _summary(original)
    assert result["cash"] == "100000.00"
    assert result["available_cash"] == "99077.65"
    assert "available_cash" not in original


@pytest.mark.parametrize("flag", ["hard_lock", "read_revoked", "pending"])
def test_uncertain_recovery_must_not_publish_spendable_cash(flag):
    original = state()
    if flag == "hard_lock": original["hard_lock"] = True
    if flag == "read_revoked": original["read_enabled"] = False
    result = _summary(original, ("pending-command",) if flag == "pending" else ())
    assert result["available_cash"] is None
    assert result["execution_status"] == "RECOVERY_REQUIRED"


def test_invalid_reservations_do_not_turn_into_negative_spendable_cash():
    original = state()
    original["orders"]["open"]["reserved_cash"] = "100001.00"
    with pytest.raises(PaperAccountError, match="PAPER_ACCOUNT_STATE_INVALID"):
        _summary(original)
