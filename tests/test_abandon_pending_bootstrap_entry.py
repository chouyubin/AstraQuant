"""Bootstrap boundary for explicitly abandoning an unverified commit."""
from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace

import pytest

import aq_next.paper_bootstrap as bootstrap
import aq_next.persistence.profile_cut_authority as authority


def _clear_application(monkeypatch):
    app = object.__new__(bootstrap.BootstrapApplication)
    app._profile_lease = SimpleNamespace(operation=nullcontext)
    app.restore_marker_status = lambda: "ABSENT"
    monkeypatch.setattr(
        authority, "assert_profile_transfer_execution_allowed",
        lambda *, profile_lease: None, raising=False,
    )
    return app


@pytest.mark.parametrize("command_key", [None, "", 7, "k" * 257])
def test_abandon_rejects_command_keys_outside_the_contract(monkeypatch, command_key):
    app = _clear_application(monkeypatch)
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.abandon_pending_durability_paper_application(
            command_key=command_key, reason="operator reviewed",
        )
    assert exc.value.code == "PAPER_APPLICATION_COMMAND_KEY_INVALID"


@pytest.mark.parametrize("reason", [None, "", 7, "r" * 257])
def test_abandon_requires_a_bounded_operator_reason(monkeypatch, reason):
    app = _clear_application(monkeypatch)
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.abandon_pending_durability_paper_application(
            command_key="operator-abandon", reason=reason,
        )
    assert exc.value.code == "PAPER_APPLICATION_REASON_INVALID"


def test_abandon_dispatch_requires_the_open_host_and_an_exact_payload(monkeypatch):
    monkeypatch.setattr(
        bootstrap, "require_issued_bootstrap_application", lambda value: value,
    )
    workbench = object.__new__(bootstrap.BootstrapWorkbench)
    workbench.application = SimpleNamespace(paper_application=None)
    with pytest.raises(bootstrap.BootstrapApplicationError) as not_ready:
        workbench._execute_admitted(
            "abandon_pending_durability", {"command_key": "k", "reason": "r"},
        )
    assert not_ready.value.code == "PAPER_BOOTSTRAP_NOT_READY"

    calls = []

    def abandon(*, command_key, reason):
        calls.append((command_key, reason))
        return {"state": "ABANDONED"}

    fake = SimpleNamespace(paper_application=object())
    fake.abandon_pending_durability_paper_application = abandon
    workbench.application = fake
    for payload in (
        {"command_key": "k"},
        {"command_key": "k", "reason": "r", "extra": 1},
        ["k", "r"],
    ):
        with pytest.raises(bootstrap.BootstrapApplicationError) as invalid:
            workbench._execute_admitted("abandon_pending_durability", payload)
        assert invalid.value.code == "PAPER_PENDING_DURABILITY_ABANDON_REQUEST_INVALID"
    assert calls == []

    assert workbench._execute_admitted(
        "abandon_pending_durability", {"command_key": "k", "reason": "r"},
    ) == {"state": "ABANDONED"}
    assert calls == [("k", "r")]

def _recover_application(monkeypatch, ledger):
    import aq_next.paper_application as paper_application

    app = object.__new__(bootstrap.BootstrapApplication)
    app._profile_lease = SimpleNamespace(operation=nullcontext)
    app.restore_marker_status = lambda: "ABSENT"
    monkeypatch.setattr(
        authority, "assert_profile_transfer_execution_allowed",
        lambda *, profile_lease: None, raising=False,
    )
    monkeypatch.setattr(
        bootstrap, "require_issued_bootstrap_application", lambda value: value,
    )
    monkeypatch.setattr(
        paper_application, "require_issued_paper_application", lambda value: value,
    )
    app._paper_application = SimpleNamespace(
        _runtime=SimpleNamespace(_ledger=ledger),
    )
    return app


def _bare_application():
    app = object.__new__(bootstrap.BootstrapApplication)
    app._profile_lease = SimpleNamespace(operation=nullcontext)
    app.restore_marker_status = lambda: "ABSENT"
    return app


@pytest.mark.parametrize("command_key", [None, "", 7, "k" * 257])
def test_recover_rejects_command_keys_outside_the_contract(monkeypatch, command_key):
    app = _bare_application()
    monkeypatch.setattr(
        authority, "assert_profile_transfer_execution_allowed",
        lambda *, profile_lease: None, raising=False,
    )
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.recover_pending_durability_paper_application(command_key=command_key)
    assert exc.value.code == "PAPER_APPLICATION_COMMAND_KEY_INVALID"


def test_recover_finishes_an_observation_the_writer_never_started(monkeypatch):
    calls = []
    ledger = SimpleNamespace(
        recover_pending_durability=lambda: calls.append("recover") or {
            "order_id": "O-1", "timing_status": "VERIFIED",
        },
    )
    app = _recover_application(monkeypatch, ledger)
    assert app.recover_pending_durability_paper_application(
        command_key="operator-recover",
    ) == {"order_id": "O-1", "timing_status": "VERIFIED"}
    assert calls == ["recover"]


def test_recover_with_nothing_pending_reports_no_observation(monkeypatch):
    # The ledger returns None while no receipt is still PENDING_DURABILITY_CHECK;
    # the operator surface must stay a mapping either way.
    app = _recover_application(
        monkeypatch, SimpleNamespace(recover_pending_durability=lambda: None),
    )
    assert app.recover_pending_durability_paper_application(
        command_key="operator-recover",
    ) == {}


def test_recover_reports_the_ledger_refusal_code(monkeypatch):
    from aq_next.persistence.ledger import LedgerError

    def refuse():
        raise LedgerError("COMMIT_TIME_UNCERTAIN")

    app = _recover_application(
        monkeypatch, SimpleNamespace(recover_pending_durability=refuse),
    )
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.recover_pending_durability_paper_application(command_key="operator-recover")
    assert exc.value.code == "COMMIT_TIME_UNCERTAIN"


def test_recover_dispatch_requires_the_open_host_and_an_exact_payload(monkeypatch):
    monkeypatch.setattr(
        bootstrap, "require_issued_bootstrap_application", lambda value: value,
    )
    workbench = object.__new__(bootstrap.BootstrapWorkbench)
    workbench.application = SimpleNamespace(paper_application=None)
    with pytest.raises(bootstrap.BootstrapApplicationError) as not_ready:
        workbench._execute_admitted("recover_pending_durability", {"command_key": "k"})
    assert not_ready.value.code == "PAPER_BOOTSTRAP_NOT_READY"

    calls = []

    def recover(*, command_key):
        calls.append(command_key)
        return {"timing_status": "VERIFIED"}

    fake = SimpleNamespace(paper_application=object())
    fake.recover_pending_durability_paper_application = recover
    workbench.application = fake
    for payload in ({"command_key": "k", "reason": "r"}, {}, ["k"]):
        with pytest.raises(bootstrap.BootstrapApplicationError) as invalid:
            workbench._execute_admitted("recover_pending_durability", payload)
        assert invalid.value.code == "PAPER_PENDING_DURABILITY_RECOVERY_REQUEST_INVALID"
    assert calls == []

    assert workbench._execute_admitted(
        "recover_pending_durability", {"command_key": "k"},
    ) == {"timing_status": "VERIFIED"}
    assert calls == ["k"]
