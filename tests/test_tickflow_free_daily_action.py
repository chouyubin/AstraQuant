from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from aq_next import paper_bootstrap
from aq_next.data import tickflow_daily
from aq_next.workbench import Workbench


def test_home_daily_action_is_read_only_and_does_not_require_runtime_status(monkeypatch):
    expected = {"status": "DATA_AVAILABLE", "quotes": [], "paper_data_eligible": False}
    monkeypatch.setattr(tickflow_daily, "query_tickflow_free_daily", lambda: expected)
    workbench = object.__new__(Workbench)
    workbench.application = None
    workbench.validation_session = None
    workbench._profile_lease = None
    workbench._runtime_status = lambda: pytest.fail("display read must not inspect or open Paper runtime")

    assert workbench.execute("tickflow_free_daily_quotes", {}) is expected


def test_home_daily_action_refuses_external_access_in_validation_session(monkeypatch):
    monkeypatch.setattr(
        tickflow_daily, "query_tickflow_free_daily",
        lambda: pytest.fail("validation session must not reach the public endpoint"),
    )
    workbench = object.__new__(Workbench)
    workbench.application = None
    workbench.validation_session = object()
    workbench._profile_lease = None

    result = workbench.execute("tickflow_free_daily_quotes", {})

    assert result["status"] == "VALIDATION_EXTERNAL_REQUEST_DISABLED"
    assert result["quotes"] == []
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False


def test_home_daily_action_rejects_unexpected_payload_before_network(monkeypatch):
    monkeypatch.setattr(
        tickflow_daily, "query_tickflow_free_daily",
        lambda: pytest.fail("invalid request must not reach the endpoint"),
    )
    workbench = object.__new__(Workbench)
    workbench.application = None
    workbench.validation_session = None
    workbench._profile_lease = None

    with pytest.raises(ValueError, match="^TICKFLOW_DAILY_REQUEST_INVALID$"):
        workbench.execute("tickflow_free_daily_quotes", {"symbol": "600000.SH"})


@pytest.mark.parametrize(
    ("action", "payload"),
    [
        ("tickflow_free_daily_quotes", {}),
        ("open_tickflow_registration", {"command_key": "fixture-command-key"}),
    ],
)
def test_bootstrap_routes_tickflow_actions_after_transfer_check_without_holding_lease(
    action, payload, monkeypatch,
):
    events = []

    class Lease:
        active = False

        @contextmanager
        def operation(self):
            assert not self.active
            self.active = True
            events.append("lease-enter")
            try:
                yield
            finally:
                self.active = False
                events.append("lease-exit")

    class CloseAdmission:
        def current_capabilities(self):
            return None, None

        @contextmanager
        def enter(self, *_args, **_kwargs):
            events.append("close-enter")
            try:
                yield SimpleNamespace(recheck=lambda: events.append("close-recheck"))
            finally:
                events.append("close-exit")

    lease = Lease()
    application = SimpleNamespace(_profile_lease=lease, paper_application=None)
    application._require_open = lambda: events.append("open-check")
    application._assert_profile = lambda: events.append("profile-check")
    application._require_transfer_execution = lambda: events.append("transfer-check")

    class RecordingWorkbench(Workbench):
        def execute(self, actual_action, actual_payload):
            events.append(("workbench", actual_action, dict(actual_payload), lease.active))
            return super().execute(actual_action, actual_payload)

    workbench = object.__new__(RecordingWorkbench)
    workbench.application = None
    workbench.validation_session = object()
    workbench._profile_lease = None
    workbench.runtime = None

    controller = object.__new__(paper_bootstrap.BootstrapWorkbench)
    controller.application = application
    controller._close_admission = CloseAdmission()
    controller._workbench_for_current_state = lambda: workbench
    monkeypatch.setattr(
        paper_bootstrap, "require_issued_bootstrap_application", lambda value: value,
    )

    result = controller.execute(action, payload)
    assert application.paper_application is None
    if action == "tickflow_free_daily_quotes":
        assert result["status"] == "VALIDATION_EXTERNAL_REQUEST_DISABLED"
        assert result["paper_data_eligible"] is False
    else:
        assert result["status"] == "OPEN_FAILED"
    assert events == [
        "close-enter", "close-recheck",
        "lease-enter", "open-check", "profile-check", "transfer-check",
        "lease-exit", ("workbench", action, payload, False),
        "close-exit",
    ]


@pytest.mark.parametrize("action", ["tickflow_free_daily_quotes", "open_tickflow_registration"])
def test_bootstrap_transfer_rejection_prevents_tickflow_dispatch(action, monkeypatch):
    class Lease:
        @contextmanager
        def operation(self):
            yield

    class CloseAdmission:
        def current_capabilities(self):
            return None, None

        @contextmanager
        def enter(self, *_args, **_kwargs):
            yield SimpleNamespace(recheck=lambda: None)

    application = SimpleNamespace(_profile_lease=Lease(), paper_application=None)
    application._require_open = lambda: None
    application._assert_profile = lambda: None

    def reject_transfer():
        raise paper_bootstrap.BootstrapApplicationError("PROFILE_TRANSFER_SOURCE_RETIRED")

    application._require_transfer_execution = reject_transfer
    controller = object.__new__(paper_bootstrap.BootstrapWorkbench)
    controller.application = application
    controller._close_admission = CloseAdmission()
    controller._workbench_for_current_state = lambda: pytest.fail(
        "transfer rejection must precede dispatch"
    )
    monkeypatch.setattr(
        paper_bootstrap, "require_issued_bootstrap_application", lambda value: value,
    )

    with pytest.raises(paper_bootstrap.BootstrapApplicationError) as exc:
        payload = {} if action == "tickflow_free_daily_quotes" else {
            "command_key": "fixture-command-key",
        }
        controller.execute(action, payload)

    assert exc.value.code == "PROFILE_TRANSFER_SOURCE_RETIRED"
