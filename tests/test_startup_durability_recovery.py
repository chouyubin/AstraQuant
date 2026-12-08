"""B4: open-time recovery of a durability observation nobody reached."""

from types import SimpleNamespace

import pytest

from aq_next.paper_application import _recover_startup_durability
from aq_next.persistence.ledger import LedgerError


def _application(ledger):
    return SimpleNamespace(_runtime=SimpleNamespace(_ledger=ledger))


def test_a_clean_account_is_left_alone():
    calls = []
    ledger = SimpleNamespace(
        snapshot=lambda: {"timing_pending": []},
        recover_pending_durability=lambda: calls.append("recover"),
    )
    assert _recover_startup_durability(_application(ledger)) == {
        "recovered": False, "code": None,
    }
    assert calls == []


def test_a_pending_commit_is_observed_before_the_worker_starts():
    calls = []
    receipt = {"timing_status": "VERIFIED", "order_id": "O-1"}
    ledger = SimpleNamespace(
        snapshot=lambda: {"timing_pending": ["buy"]},
        recover_pending_durability=lambda: calls.append("recover") or receipt,
    )
    result = _recover_startup_durability(_application(ledger))
    assert result == {"recovered": True, "code": None, "result": receipt}
    assert calls == ["recover"]


def test_an_unprovable_window_reports_the_code_and_leaves_the_latch():
    def refuse():
        raise LedgerError("COMMIT_TIME_UNCERTAIN")

    ledger = SimpleNamespace(
        snapshot=lambda: {"timing_pending": ["buy"]},
        recover_pending_durability=refuse,
    )
    assert _recover_startup_durability(_application(ledger)) == {
        "recovered": False, "code": "COMMIT_TIME_UNCERTAIN",
    }


@pytest.mark.parametrize("broken", ["snapshot", "recover"])
def test_an_unreadable_store_never_aborts_open(broken):
    def boom():
        raise OSError("store moved")

    ledger = SimpleNamespace(
        snapshot=(boom if broken == "snapshot" else (lambda: {"timing_pending": ["buy"]})),
        recover_pending_durability=(boom if broken == "recover" else (lambda: None)),
    )
    assert _recover_startup_durability(_application(ledger)) == {
        "recovered": False, "code": "OSError",
    }
