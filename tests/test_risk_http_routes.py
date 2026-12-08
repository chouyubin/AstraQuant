"""HTTP contract for /api/risk-policy, lock operations, and /api/events."""
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import json
from threading import Thread
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.risk_event_stream import RiskEventStream
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.round_quota_ledger import RoundQuotaLedger, RoundQuotaLedgerError
from aq_next.paper_scheduler import PaperSchedulerError
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.web import Handler, handler_for_workbench
from aq_next.workbench import Workbench

from test_workbench import issued_application  # noqa: F401


@contextmanager
def risk_serving(application, hub):
    bench = Workbench(application.profile_dir, application=application)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(bench))
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = "http://127.0.0.1:" + str(server.server_port)
    try:
        with urlopen(root + "/workbench.js", timeout=3) as response:
            import re
            token = json.loads(re.match(r"window.__AQN_TOKEN=(.*?);", response.read().decode())[1])
        yield root, token
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _get(root, path, token=None):
    headers = {"X-AQN-CSRF": token} if token else {}
    request = Request(root + path, headers=headers)
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def _put(root, path, payload, token):
    request = Request(root + path, data=json.dumps(payload).encode(), method="PUT",
        headers={"Content-Type": "application/json", "X-AQN-CSRF": token})
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def _post(root, path, payload, token):
    request = Request(root + path, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": token})
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


@pytest.fixture
def risk_app(isolated_profile_lease_factory, issued_application, tmp_path):
    application = issued_application
    account_id = application.spec.account_id
    risk_path = application.profile_dir / "paper-risk.sqlite3"
    hub = {
        "risk_store": RiskPolicyStore(risk_path, profile_lease=application._profile_lease),
        "lock_store": RiskLockStore(risk_path, profile_lease=application._profile_lease),
        "quota_ledger": RoundQuotaLedger(risk_path, profile_lease=application._profile_lease),
        "event_stream": RiskEventStream(risk_path, profile_lease=application._profile_lease),
        "account_id": account_id,
    }
    application._risk_components = hub
    return application, hub, account_id


def test_get_policy_requires_account(risk_app):
    application, _hub, _account = risk_app
    with risk_serving(application, None) as (root, _token):
        status, body = _get(root, "/api/risk-policy")
    assert status == 200
    assert "risk_policy_version" in body
    assert body["risk_policy_version"] >= 1


def test_policy_preview_confirm_is_pending_and_version_conflicts_are_explicit(risk_app):
    application, hub, account = risk_app
    with risk_serving(application, None) as (root, token):
        status, body = _get(root, "/api/risk-policy", token)
        assert status == 200
        version = body["risk_policy_version"]
        # The former save endpoint can no longer change the active policy.
        status, body = _put(root, "/api/risk-policy", {
            "base_risk_policy_version": version, "confirmation": "USER_INTENT",
            "patch": {"mode": "RESEARCH_ONLY"},
        }, token)
        assert status == 409
        assert body["code"] == "RISK_POLICY_NEXT_ROUND_CONFIRMATION_REQUIRED"
        assert hub["risk_store"].read(account)["risk_policy_version"] == version

        patch = {"mode": "RESEARCH_ONLY"}
        status, body = _post(root, "/api/risk-policy/preview", {
            "base_risk_policy_version": version, "patch": patch,
        }, token)
        assert status == 200
        assert body["policy"]["mode"] == "NORMAL"
        assert body["candidate_policy"]["mode"] == "RESEARCH_ONLY"
        assert body["candidate_risk_policy_version"] == version + 1
        candidate_digest = body["candidate_digest"]
        assert hub["risk_store"].read(account)["risk_policy_version"] == version

        status, body = _post(root, "/api/risk-policy/confirm", {
            "base_risk_policy_version": version, "patch": patch,
            "approval_id": "http-approval-1",
        }, token)
        assert status == 403
        assert body["code"] == "FORBIDDEN_RISK_WRITE"

        confirm_payload = {
            "base_risk_policy_version": version, "patch": patch,
            "approval_id": "http-approval-1", "candidate_digest": candidate_digest,
            "confirmation": "USER_INTENT",
        }
        status, body = _post(root, "/api/risk-policy/confirm", confirm_payload, token)
        assert status == 200
        assert body["status"] == "PENDING"
        assert body["risk_policy_version"] == version
        assert body["pending_activation"]["candidate_risk_policy_version"] == version + 1
        assert hub["risk_store"].read(account)["policy"]["mode"] == "NORMAL"

        status, replay = _post(root, "/api/risk-policy/confirm", confirm_payload, token)
        assert status == 200 and replay["pending_activation"] == body["pending_activation"]
        status, body = _get(root, "/api/risk-policy", token)
        assert status == 200 and body["risk_policy_version"] == version
        assert body["activation"]["pending"]["approval_id"] == "http-approval-1"
        assert body["activation"]["pending"]["status"] == "PENDING"

        # A background owner update makes a reviewed old version conflict.
        hub["risk_store"].save_system_recovery(
            account, version, {"mode": "RESEARCH_ONLY"}, actor="SYSTEM_HTTP_TEST",
        )
        status, body = _post(root, "/api/risk-policy/preview", {
            "base_risk_policy_version": version, "patch": {"mode": "NORMAL"},
        }, token)
        assert status == 409
        assert body["code"] == "RISK_POLICY_VERSION_CONFLICT"
        # 0 value invalid in preview as well as at approval.
        status, body = _post(root, "/api/risk-policy/preview", {
            "base_risk_policy_version": version + 1,
            "patch": {"rules": {"round_max_buy_qty": 0}},
        }, token)
        assert status == 422
        assert body["code"] == "RISK_POLICY_VALUE_INVALID"


def test_policy_confirmation_requires_csrf(risk_app):
    application, _hub, _account = risk_app
    with risk_serving(application, None) as (root, token):
        status, body = _post(root, "/api/risk-policy/confirm", {
            "base_risk_policy_version": 1,
            "patch": {"mode": "REDUCE_ONLY"},
            "approval_id": "csrf-rejected-approval",
            "candidate_digest": "a" * 64,
            "confirmation": "USER_INTENT",
        }, "wrong-token")
        assert status == 403
        assert body.get("code", body.get("error")) == "CSRF_REJECTED"


def test_events_shape_and_limit_cap(risk_app):
    application, hub, account = risk_app
    stream = hub["event_stream"]
    for seq in range(3):
        stream.append_event("TEST", seq, "RISK_EVALUATED", trading_day="2026-09-30",
            account_id=account, payload={"outcome": "PASS", "role": "synthesizer"},
            round_key="paper-task-x", task_key="paper-task-x", symbol="000001.SZ",
            severity="INFO", digest=None)
    with risk_serving(application, None) as (root, _token):
        status, body = _get(root, "/api/events?since=0&limit=1000")
        assert status == 200
        assert isinstance(body["events"], list) and len(body["events"]) == 3
        assert body["latest_event_id"] >= 3
        # next_since is None when exhausted (has_more=False)
        assert body["has_more"] is False and body["next_since"] is None
        status, body = _get(root, "/api/events?since=0&event_type=RISK_EVALUATED")
        assert status == 200 and len(body["events"]) == 3
        status, body = _get(root, "/api/events?since=0&result=REJECT")
        assert status == 200 and len(body["events"]) == 0


def test_events_requires_ready_account(risk_app):
    # 装配层现在总是构建 hub（fail-open 装配）；无账户/无装配时才 503。
    application, _hub, _account = risk_app
    with risk_serving(application, None) as (root, _token):
        status, body = _get(root, "/api/events")
    assert status == 200
    assert body["has_more"] in (True, False)


def test_events_reports_open_host_recovery_not_ready_without_stopped_history_fallback():
    bootstrap = SimpleNamespace(
        restore_marker_status=lambda: "ABSENT",
        paper_application=SimpleNamespace(
            _risk_hub_error="RISK_GATE_NOT_READY",
            _host_recovery_pending=lambda: True,
        ),
    )

    class OpenHostWithoutRiskHubHandler(Handler):
        legacy_enabled = False
        _aqn_bootstrap = bootstrap

        @property
        def workbench(self):
            return SimpleNamespace(application=SimpleNamespace(risk_hub=None))

        def _stopped_profile_history_owner(self, *_args, **_kwargs):
            pytest.fail("open Paper host must not use stopped-profile history")

        def log_message(self, _format, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), OpenHostWithoutRiskHubHandler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = "http://127.0.0.1:" + str(server.server_port)
    try:
        status, body = _get(root, "/api/events?since=0&limit=50")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    assert status == 503
    assert body["status"] == "NOT_READY"
    assert body["code"] == body["reason_code"] == "PAPER_HOST_RECOVERY_NOT_VALIDATED"
    assert "恢复状态尚未核验" in body["error"]


def test_error_body_has_no_internal_paths(risk_app):
    application, _hub, _account = risk_app
    with risk_serving(application, None) as (root, token):
        status, body = _post(root, "/api/risk-policy/preview",
            {"base_risk_policy_version": 999, "patch": {"mode": "NORMAL"}}, token)
    assert status == 409
    assert "paper-risk.sqlite3" not in json.dumps(body)
    assert "\\\\" not in json.dumps(body)


@pytest.mark.parametrize("error,status,code", [
    (RoundQuotaLedgerError("QUOTA_MIGRATION_REQUIRED", "private/account.sqlite3"), 409, "QUOTA_MIGRATION_REQUIRED"),
    (PaperSchedulerError("CLOCK_NOT_TRUSTED", "private/account.sqlite3"), 503, "CLOCK_NOT_TRUSTED"),
    (RuntimeError("private/account.sqlite3"), 503, "RISK_GATE_NOT_READY"),
])
def test_current_round_failure_is_a_visible_safe_response(risk_app, error, status, code):
    application, hub, _account = risk_app

    def unavailable():
        raise error

    hub["quota_ledger"].current_round_key = unavailable
    with risk_serving(application, None) as (root, _token):
        response_status, body = _get(root, "/api/risk-policy")
    assert response_status == status
    assert body == {"error": code, "code": code}
    assert "private" not in json.dumps(body)
